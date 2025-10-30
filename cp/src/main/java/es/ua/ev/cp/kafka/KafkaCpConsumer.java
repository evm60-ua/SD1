package es.ua.ev.cp.kafka;

import es.ua.ev.cp.model.CpData;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class KafkaCpConsumer implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    private final CpData cpData;

    public KafkaCpConsumer(String bootstrapServers, String groupId, String topic, CpData cpData) {
        this.cpData = cpData;

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", groupId);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
    }

    @Override
    public void run() {
        System.out.println("[CP] Escuchando eventos Kafka...");
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    if (record.key().equals(cpData.getId())) {
                        System.out.println("[CP] Mensaje recibido: " + record.value());
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("[CP] Error en el consumidor Kafka: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }
}
