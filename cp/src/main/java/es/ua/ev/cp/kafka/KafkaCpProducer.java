package es.ua.ev.cp.kafka;

import com.google.gson.Gson;
import es.ua.ev.cp.model.CpData;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class KafkaCpProducer {

    private final KafkaProducer<String, String> producer;
    private final String topic = "ev-events";  // Fijo, mismo que usa CENTRAL
    private final Gson gson = new Gson();

    public KafkaCpProducer(String bootstrapServers) {

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        this.producer = new KafkaProducer<>(props);
    }

    public void sendEvent(CpData data) {
        try {
            String json = gson.toJson(data);
            producer.send(new ProducerRecord<>(topic, data.getId(), json));

            System.out.println("[CP → Kafka] Enviado: " + json);

        } catch (Exception e) {
            System.err.println("[CP] Error enviando a Kafka: " + e.getMessage());
        }
    }
}
