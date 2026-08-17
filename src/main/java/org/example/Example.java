package org.example;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.regex.Pattern;

/*

This example demonstrates a kafka consumer bug.  If you use regex to subscribe to a topic, and then delete that topic
the consumer gets stuck and accepts no new messages from other subscribed topics.



 */

public class Example {
    private static final String TOPIC1 = "example-messages-topic1"; // we'll delete this one after running for a bit
    private static final String TOPIC2 = "example-messages-topic2";
    private static EmbeddedKafkaServer kafkaServer = new EmbeddedKafkaServer();

    private static final ExecutorService pool = Executors.newCachedThreadPool();
    public static void main(String[] args) throws Exception {

        kafkaServer.startup();

        // write 10 messages 1 second apart
        Future<?> producerFuture = pool.submit(Example::producer1);

        // write 100 messages 1 second apart
        pool.submit(Example::producer2);
        Future<?> consumerFuture = pool.submit(Example::consumer);

        // after finishing writing 10 messages delete the topic, which triggers the bug
        producerFuture.get();
        System.out.println("Deleting topic");
        deleteTopic1();


        // run for 60 seconds
        System.out.println("Sleeping main thread for 60 seconds");
        Thread.sleep(60000);


        pool.shutdown();
        kafkaServer.shutdown();
        System.out.println("Done");
    }
    private static void deleteTopic1() {
        final Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaServer.bootstrapServer());

        try (AdminClient adminClient = AdminClient.create(properties)) {
            adminClient.deleteTopics(List.of(TOPIC1));
        }
    }

    private static void producer1() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaServer.bootstrapServer());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            for (int i = 1; i <= 10; i++) {
                producer.send(new ProducerRecord<>(TOPIC1, "producer1 message " + i));
                producer.flush();
                Thread.sleep(1_000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Producer was interrupted", e);
        }
    }

    private static void producer2() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaServer.bootstrapServer());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            for (int i = 1; i <= 100; i++) {
                producer.send(new ProducerRecord<>(TOPIC2, "producer2 message " + i));
                producer.flush();
                Thread.sleep(1_000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Producer was interrupted", e);
        }
    }

    private static void consumer() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaServer.bootstrapServer());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "example-consumer");
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(Pattern.compile("example-messages.*")); // regex subscribe required to exhibit issue

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(Integer.MAX_VALUE));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.println(record.value());
                }
                System.out.println("polled..");
            }
        }
    }
}