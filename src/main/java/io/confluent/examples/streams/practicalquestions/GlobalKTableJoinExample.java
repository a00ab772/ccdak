package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

public class GlobalKTableJoinExample {

    public static final String ORDERS_TOPIC = "orders";
    public static final String CUSTOMERS_TOPIC = "customers";
    public static final String ENRICHED_TOPIC = "orders-enriched";
    public static final String CUSTOMERS_STORE = "customers-global-store";

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        // Clave: customerId, Valor: nombre/segmento (ej. "Ana|VIP")
        GlobalKTable<String, String> customers = builder.globalTable(
                CUSTOMERS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()),
                Materialized.as(CUSTOMERS_STORE)
        );

        // Clave: orderId, Valor: "<customerId>:<amount>" (ej. "c-10:150EUR")
        KStream<String, String> orders = builder.stream(
                ORDERS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        KStream<String, String> enrichedOrders = orders.join(
                customers,
                (orderId, orderValue) -> extractCustomerId(orderValue),
                (orderValue, customerValue) -> orderValue + " -> " + customerValue
        );

        enrichedOrders.to(
                ENRICHED_TOPIC,
                Produced.with(Serdes.String(), Serdes.String())
        );

        return builder.build();
    }

    private static String extractCustomerId(String orderValue) {
        if (orderValue == null) {
            return null;
        }
        int separatorIndex = orderValue.indexOf(':');
        return separatorIndex > 0 ? orderValue.substring(0, separatorIndex) : orderValue;
    }
}