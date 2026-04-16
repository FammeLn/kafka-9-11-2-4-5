package com.example.kafkastreamsktable;

import com.example.kafkastreamsktable.model.DepartmentInfo;
import com.example.kafkastreamsktable.model.EnrichedPurchase;
import com.example.kafkastreamsktable.model.Purchase;
import com.example.kafkastreamsktable.serde.DoubleSerde;
import com.example.kafkastreamsktable.serde.JsonSerde;
import com.example.kafkastreamsktable.serde.PurchaseSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueStore;

import java.time.Duration;

/**
 * RU: Построение topology для всех ключевых концепций главы 5.
 * EN: Topology builder covering all key Chapter 5 concepts.
 */
public final class StreamsTopologyFactory {
    private StreamsTopologyFactory() {
    }

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        PurchaseSerde purchaseSerde = new PurchaseSerde();
        JsonSerde<DepartmentInfo> departmentSerde = new JsonSerde<>(DepartmentInfo.class);
        JsonSerde<EnrichedPurchase> enrichedSerde = new JsonSerde<>(EnrichedPurchase.class);
        DoubleSerde doubleSerde = new DoubleSerde();

        KStream<String, Purchase> purchases = builder.stream(
                Chapter5Config.PURCHASES_TOPIC,
                Consumed.with(Serdes.String(), purchaseSerde)
        );

        // RU: Event stream — каждое событие отдельно (KStream семантика).
        // EN: Event stream — every event is represented independently (KStream semantics).
        purchases.peek((key, purchase) -> System.out.printf(
                "[KSTREAM] Chapter 5.1: Event stream record → key=%s, department=%s, amount=%.2f%n",
                key,
                purchase.getDepartment(),
                purchase.getAmount()
        ));

        KTable<String, DepartmentInfo> departmentTable = builder.table(
                Chapter5Config.DEPARTMENTS_TOPIC,
                Consumed.with(Serdes.String(), departmentSerde)
        );

        GlobalKTable<String, DepartmentInfo> globalDepartmentTable = builder.globalTable(
                Chapter5Config.DEPARTMENTS_GLOBAL_TOPIC,
                Consumed.with(Serdes.String(), departmentSerde)
        );

        KStream<String, Purchase> purchasesByDepartment = purchases.selectKey((key, purchase) -> purchase.getDepartment());
        KGroupedStream<String, Purchase> groupedByDepartment = purchasesByDepartment.groupByKey(
                Grouped.with(Serdes.String(), purchaseSerde)
        );

        // RU: KTable aggregation -> update stream/changelog (latest value per key).
        // EN: KTable aggregation -> update stream/changelog (latest value per key).
        KTable<String, Double> totalSalesPerDepartment = groupedByDepartment.aggregate(
                () -> 0.0,
                (department, purchase, total) -> round2(total + purchase.getAmount()),
                Materialized.<String, Double, KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>as(Chapter5Config.SALES_STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(doubleSerde)
        );

        totalSalesPerDepartment.toStream().peek((department, total) -> {
            System.out.println("[KTABLE] Chapter 5.1: Update stream (changelog) — only latest value per key");
            System.out.printf("[AGG] Chapter 5.3: Aggregated total sales for department=%s → %.2f%n", department, total);
        }).to(Chapter5Config.SALES_PER_DEPT_TOPIC, Produced.with(Serdes.String(), doubleSerde));

        TimeWindows tumblingWindow = TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30));
        groupedByDepartment
                .windowedBy(tumblingWindow)
                .count(Materialized.as(Chapter5Config.TUMBLING_STORE))
                .toStream()
                .peek((windowedDept, count) -> logWindow("Tumbling", windowedDept, count));

        TimeWindows hoppingWindow = TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30)).advanceBy(Duration.ofSeconds(10));
        groupedByDepartment
                .windowedBy(hoppingWindow)
                .count(Materialized.as(Chapter5Config.HOPPING_STORE))
                .toStream()
                .peek((windowedDept, count) -> logWindow("Hopping", windowedDept, count));

        groupedByDepartment
                .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofSeconds(20)))
                .count(Materialized.as(Chapter5Config.SESSION_STORE))
                .toStream()
                .peek((windowedDept, count) -> System.out.printf(
                        "[WINDOW] Chapter 5.3: Session window count → department=%s, start=%d, end=%d, count=%d%n",
                        windowedDept.key(),
                        windowedDept.window().start(),
                        windowedDept.window().end(),
                        count
                ));

        purchasesByDepartment.leftJoin(
                        departmentTable,
                        (purchase, departmentInfo) -> new EnrichedPurchase(purchase, departmentInfo, "KTable"),
                        Joined.with(Serdes.String(), purchaseSerde, departmentSerde)
                )
                .peek((department, enriched) -> System.out.printf(
                        "[JOIN] Chapter 5.3.3: KStream-KTable join completed → department=%s, manager=%s%n",
                        department,
                        enriched.getDepartmentInfo() == null ? "n/a" : enriched.getDepartmentInfo().getManager()
                ));

        purchases.leftJoin(
                        globalDepartmentTable,
                        (customerId, purchase) -> purchase.getDepartment(),
                        (purchase, departmentInfo) -> new EnrichedPurchase(purchase, departmentInfo, "GlobalKTable")
                )
                .peek((customerId, enriched) -> System.out.printf(
                        "[GLOBAL] Chapter 5.4: GlobalKTable lookup completed → customer=%s, department=%s, region=%s%n",
                        customerId,
                        enriched.getPurchase().getDepartment(),
                        enriched.getDepartmentInfo() == null ? "n/a" : enriched.getDepartmentInfo().getRegion()
                ));

        return builder.build();
    }

    private static void logWindow(String windowType, Windowed<String> windowedDept, long count) {
        System.out.printf(
                "[WINDOW] Chapter 5.3: %s window (30 seconds) count → department=%s, start=%d, end=%d, count=%d%n",
                windowType,
                windowedDept.key(),
                windowedDept.window().start(),
                windowedDept.window().end(),
                count
        );
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
