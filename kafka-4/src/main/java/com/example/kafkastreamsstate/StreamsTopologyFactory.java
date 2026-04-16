package com.example.kafkastreamsstate;

import com.example.kafkastreamsstate.model.Customer;
import com.example.kafkastreamsstate.model.EnrichedPurchase;
import com.example.kafkastreamsstate.model.Purchase;
import com.example.kafkastreamsstate.model.RewardAccumulator;
import com.example.kafkastreamsstate.serde.JsonSerde;
import com.example.kafkastreamsstate.timestamp.PurchaseTimestampExtractor;
import com.example.kafkastreamsstate.transform.RewardValueTransformer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.processor.WallclockTimestampExtractor;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.StreamsBuilder;

import java.time.Duration;

/**
 * RU: Сборка Kafka Streams topology для главы 4.
 * EN: Builds Kafka Streams topology for Chapter 4.
 */
public final class StreamsTopologyFactory {
    private StreamsTopologyFactory() {
    }

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        JsonSerde<Purchase> purchaseSerde = new JsonSerde<>(Purchase.class);
        JsonSerde<Customer> customerSerde = new JsonSerde<>(Customer.class);
        JsonSerde<EnrichedPurchase> enrichedSerde = new JsonSerde<>(EnrichedPurchase.class);
        JsonSerde<RewardAccumulator> rewardSerde = new JsonSerde<>(RewardAccumulator.class);

        // RU: Инициализируем persistent state store для RewardAccumulator.
        // EN: Initialize persistent state store for RewardAccumulator.
        KeyValueBytesStoreSupplier storeSupplier = Stores.persistentKeyValueStore(Chapter4Config.REWARD_STORE_NAME);
        builder.addStateStore(
                Stores.keyValueStoreBuilder(storeSupplier, Serdes.String(), rewardSerde)
        );

        KStream<String, Purchase> purchases = builder.stream(
                Chapter4Config.PURCHASES_TOPIC,
                Consumed.with(Serdes.String(), purchaseSerde)
                        .withTimestampExtractor(new PurchaseTimestampExtractor())
        );

        KStream<String, Customer> customers = builder.stream(
                Chapter4Config.CUSTOMERS_TOPIC,
                // RU: Явно показываем wall-clock extractor для reference stream.
                // EN: Explicitly use wall-clock extractor for reference stream.
                Consumed.with(Serdes.String(), customerSerde)
                        .withTimestampExtractor(new WallclockTimestampExtractor())
        );

        KStream<String, EnrichedPurchase> enriched = purchases.join(
                        customers,
                        EnrichedPurchase::new,
                        JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(10)),
                        StreamJoined.with(Serdes.String(), purchaseSerde, customerSerde)
                )
                .peek((customerId, value) -> System.out.printf(
                        "[JOIN] Chapter 4.4: Joining streams for added insight → enriched purchase (customerId=%s)%n",
                        customerId
                ));

        KStream<String, RewardAccumulator> rewards = enriched.transformValues(
                () -> new RewardValueTransformer(Chapter4Config.REWARD_STORE_NAME),
                Named.as("reward-transformer"),
                Chapter4Config.REWARD_STORE_NAME
        );

        rewards.peek((customerId, reward) -> System.out.printf(
                        "[SINK] Chapter 4.2/4.3: forwarding updated rewards to topic \"%s\" for customer=%s%n",
                        Chapter4Config.REWARDS_TOPIC,
                        customerId
                ))
                .to(Chapter4Config.REWARDS_TOPIC, Produced.with(Serdes.String(), rewardSerde));

        return builder.build();
    }
}
