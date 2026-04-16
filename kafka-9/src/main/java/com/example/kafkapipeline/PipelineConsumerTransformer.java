package com.example.kafkapipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * RU: Consumer + Transformation + Sink.
 * EN: Consumer + Transformation + Sink.
 *
 * RU: Демонстрация концепций главы 9:
 * - Transformations: обогащаем событие как SMT.
 * - Reliability: manual commit offset только после обработки.
 * - Failure handling: невалидные события отправляются в DLQ и лог.
 * - Coupling and agility: output topic опционален и легко отключается.
 * EN: Chapter 9 concepts:
 * - Transformations: enrich event in SMT-like style.
 * - Reliability: manual offset commit after processing.
 * - Failure handling: invalid events go to DLQ and sink log.
 * - Coupling and agility: output topic is optional and easily toggled.
 */
public class PipelineConsumerTransformer implements Runnable {
    private final String inputTopic;
    private final String outputTopic;
    private final String dlqTopic;
    private final int expectedMessages;
    private final boolean writeToOutputTopic;
    private final ObjectMapper mapper = new ObjectMapper();

    public PipelineConsumerTransformer(
            String inputTopic,
            String outputTopic,
            String dlqTopic,
            int expectedMessages,
            boolean writeToOutputTopic
    ) {
        this.inputTopic = inputTopic;
        this.outputTopic = outputTopic;
        this.dlqTopic = dlqTopic;
        this.expectedMessages = expectedMessages;
        this.writeToOutputTopic = writeToOutputTopic;
    }

    @Override
    public void run() {
        Path sinkPath = Path.of("pipeline-sink.log");
        int handledMessages = 0;
        int emptyPolls = 0;
        final int maxIdlePolls = 30;

        try (
                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(PipelineConfig.consumerProperties());
                KafkaProducer<String, String> producer = new KafkaProducer<>(PipelineConfig.producerProperties());
                BufferedWriter sinkWriter = Files.newBufferedWriter(
                        sinkPath,
                        StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        StandardOpenOption.WRITE
                )
        ) {
            consumer.subscribe(List.of(inputTopic));
            System.out.printf("[CONSUMER] 🚀 Subscribed to topic: %s, group.id=%s%n", inputTopic, PipelineConfig.CONSUMER_GROUP);

            while (emptyPolls < maxIdlePolls) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    emptyPolls++;
                    if (handledMessages >= expectedMessages && emptyPolls >= 3) {
                        break;
                    }
                    continue;
                }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    handledMessages++;
                    try {
                        String transformedJson = transform(record);
                        sinkWriter.write(transformedJson);
                        sinkWriter.newLine();
                        sinkWriter.flush();

                        System.out.println(
                                "[CONSUMER] 🔄 Transformation (SMT-style): добавлено поле \"processed\": true"
                        );
                        System.out.println("[CONSUMER] 🧾 Sink: transformed event written to pipeline-sink.log");

                        if (writeToOutputTopic) {
                            producer.send(new ProducerRecord<>(outputTopic, record.key(), transformedJson)).get();
                            System.out.printf(
                                    "[CONSUMER] 📤 Coupling & agility: event forwarded to topic \"%s\"%n",
                                    outputTopic
                            );
                        }
                    } catch (Exception processingError) {
                        handleFailure(record, processingError, producer, sinkWriter);
                    }
                }

                // RU: Manual commit после обработки batch — классическая надежная схема consumer-пайплайна.
                // EN: Manual commit after batch processing is a common reliable pipeline pattern.
                consumer.commitSync();
                System.out.println("[CONSUMER] 📦 Reliability: offset committed");
            }
        } catch (Exception e) {
            System.err.printf("[CONSUMER] ❌ Consumer stopped due to unrecoverable error: %s%n", e.getMessage());
        }
    }

    private String transform(ConsumerRecord<String, String> record) throws Exception {
        JsonNode parsed = mapper.readTree(record.value());
        if (!parsed.isObject()) {
            throw new IllegalArgumentException("Expected JSON object payload");
        }

        ObjectNode node = (ObjectNode) parsed;
        node.put("processed", true);
        node.put("processedAt", Instant.now().toString());
        node.put("pipelineStage", "consumer-transform-sink");
        node.put("transformVersion", "v1");

        // RU: Дополнительные metadata помогают трассировке и agility при эволюции пайплайна.
        // EN: Additional metadata improves traceability and agility as pipelines evolve.
        node.put("sourceTopic", record.topic());
        node.put("sourcePartition", record.partition());
        node.put("sourceOffset", record.offset());

        return node.toString();
    }

    private void handleFailure(
            ConsumerRecord<String, String> record,
            Exception error,
            KafkaProducer<String, String> producer,
            BufferedWriter sinkWriter
    ) {
        try {
            ObjectNode failure = mapper.createObjectNode();
            failure.put("status", "FAILED");
            failure.put("errorType", error.getClass().getSimpleName());
            failure.put("errorMessage", error.getMessage());
            failure.put("rawPayload", record.value());
            failure.put("key", record.key());
            failure.put("failedAt", Instant.now().toString());
            failure.put("sourceTopic", record.topic());
            failure.put("sourceOffset", record.offset());

            String failureJson = failure.toString();
            sinkWriter.write(failureJson);
            sinkWriter.newLine();
            sinkWriter.flush();

            producer.send(new ProducerRecord<>(dlqTopic, record.key(), failureJson)).get();
            System.err.println("[CONSUMER] ⚠️ Failure handling: сообщение отправлено в DLQ и записано в sink-log");
        } catch (Exception dlqError) {
            // RU: Ошибку не скрываем: логируем явно, чтобы оператор увидел инцидент.
            // EN: No silent failure: explicitly log DLQ handling issues for operators.
            System.err.printf("[CONSUMER] ❌ DLQ handling failed: %s%n", dlqError.getMessage());
        }
    }
}
