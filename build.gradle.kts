plugins {
    id("java")
}

group = "org.example"
version = "1.0-SNAPSHOT"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(17)) // o 8 / 11 si usas otro JDK
    }
}

repositories {
    mavenCentral()
    maven { url = uri("https://packages.confluent.io/maven/") }
}

val kafkaVersion = "3.7.1"
val confluentVersion = "7.6.1"
val avroVersion = "1.9.1"
val scalaVersion = "2.13.2"
val kafkaScalaVersion = "2.13"

val avroTools by configurations.creating

dependencies {
    implementation("org.apache.kafka:kafka-clients:$kafkaVersion")
    implementation("org.apache.kafka:kafka-streams:$kafkaVersion")
    implementation("org.apache.avro:avro:$avroVersion")
    implementation("io.confluent:kafka-avro-serializer:$confluentVersion")
    implementation("io.confluent:kafka-streams-avro-serde:$confluentVersion")
    implementation("io.confluent:monitoring-interceptors:$confluentVersion")
    avroTools("org.apache.avro:avro-tools:$avroVersion")

    testImplementation("org.apache.kafka:kafka-clients:$kafkaVersion")
    testImplementation("org.apache.kafka:kafka-streams:$kafkaVersion")
    testImplementation("org.apache.kafka:kafka-streams-test-utils:$kafkaVersion")
    testImplementation("io.confluent:common-utils:$confluentVersion")
    testImplementation("org.scala-lang:scala-library:$scalaVersion")
    testImplementation("org.apache.kafka:kafka_${kafkaScalaVersion}:$kafkaVersion")
    testImplementation("org.apache.kafka:kafka_${kafkaScalaVersion}:$kafkaVersion:test")
    testImplementation("io.confluent:kafka-schema-registry:$confluentVersion")
    testImplementation("io.confluent:kafka-schema-registry:$confluentVersion:tests")
    testImplementation("junit:junit:4.13.2")
    testImplementation("org.hamcrest:hamcrest:2.2")
    testImplementation("org.mockito:mockito-core:5.14.2")
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.10.2")
    testRuntimeOnly("org.junit.vintage:junit-vintage-engine:5.10.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.10.2")
}

val avroSchemaDir = layout.projectDirectory.dir("src/main/resources/resources/avro/io/confluent/examples/streams")
val avroGeneratedDir = layout.buildDirectory.dir("generated-sources/avro")
val avroSchemas = fileTree(avroSchemaDir) { include("**/*.avsc") }

val generateAvro by tasks.registering(JavaExec::class) {
    group = "build"
    description = "Generate Avro Java sources from .avsc schemas"
    classpath = avroTools
    mainClass.set("org.apache.avro.tool.Main")

    inputs.files(avroSchemas)
        .withPathSensitivity(PathSensitivity.RELATIVE)
        .skipWhenEmpty()
    outputs.dir(avroGeneratedDir)

    doFirst {
        delete(avroGeneratedDir)
        mkdir(avroGeneratedDir)
        val files = avroSchemas.files.sortedBy { it.absolutePath }
        if (files.isNotEmpty()) {
            args = listOf("compile", "-string", "schema") +
                    files.map { it.absolutePath } +
                    listOf(avroGeneratedDir.get().asFile.absolutePath)
        }
    }
}

sourceSets {
    main {
        java {
            srcDir(avroGeneratedDir)
        }
    }
}

tasks.named("compileJava") {
    dependsOn(generateAvro)
}

val legacyTestExcludes = listOf(
    "io/confluent/examples/streams/kafka/**",
    "io/confluent/examples/streams/zookeeper/**",
    "io/confluent/examples/streams/streamsdsl/joining/ks_gkt/**",
    "io/confluent/examples/streams/utils/**"
)

tasks.named<JavaCompile>("compileTestJava") {
    exclude(legacyTestExcludes)
}

tasks.test {
    useJUnitPlatform()
    exclude(legacyTestExcludes)
}