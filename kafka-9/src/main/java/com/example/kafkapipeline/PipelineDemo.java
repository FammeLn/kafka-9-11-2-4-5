package com.example.kafkapipeline;

/**
 * RU: Точка входа в демонстрацию Chapter 9.
 * EN: Entry point for the Chapter 9 demonstration.
 *
 * RU: Запускаем producer и consumer в отдельных потоках, чтобы показать "настоящий" pipeline.
 * EN: Producer and consumer run in separate threads to mimic a real streaming pipeline.
 */
public class PipelineDemo {

    public static void main(String[] args) {
        System.out.println("==========================================================");
        System.out.println(" KafkaPipelineDemo-Chapter9 | Building Data Pipelines");
        System.out.println("==========================================================");
        System.out.printf("[MAIN] Bootstrap servers: %s%n", PipelineConfig.BOOTSTRAP_SERVERS);
        System.out.printf("[MAIN] Topics: input=%s, output=%s, dlq=%s%n",
                PipelineConfig.INPUT_TOPIC, PipelineConfig.OUTPUT_TOPIC, PipelineConfig.DLQ_TOPIC);

        Thread consumerThread = new Thread(
                new PipelineConsumerTransformer(
                        PipelineConfig.INPUT_TOPIC,
                        PipelineConfig.OUTPUT_TOPIC,
                        PipelineConfig.DLQ_TOPIC,
                        PipelineConfig.MESSAGE_COUNT,
                        PipelineConfig.WRITE_TO_OUTPUT_TOPIC
                ),
                "pipeline-consumer-thread"
        );

        Thread producerThread = new Thread(
                new DemoClickProducer(PipelineConfig.INPUT_TOPIC, PipelineConfig.MESSAGE_COUNT),
                "pipeline-producer-thread"
        );

        consumerThread.start();
        safeSleep(1500);
        producerThread.start();

        try {
            producerThread.join();
            consumerThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("[MAIN] Interrupted while waiting for threads to finish.");
        }

        System.out.println("[MAIN] ✅ Demo complete. Check pipeline-sink.log for sink output.");
    }

    private static void safeSleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
