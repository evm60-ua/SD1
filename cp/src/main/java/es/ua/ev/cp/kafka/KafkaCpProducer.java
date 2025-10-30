package es.ua.ev.cp.kafka;

import com.google.gson.Gson;
import es.ua.ev.cp.model.CpData;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class KafkaCpProducer {
    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final Gson gson = new Gson();

    public KafkaCpProducer(String bootstrapServers, String topic) {
        this.topic = topic;

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        this.producer = new KafkaProducer<>(props);
    }

    public void sendEvent(CpData data, String action) {
        try {
            String message = gson.toJson(new EventMessage(data, action));
            producer.send(new ProducerRecord<>(topic, data.getId(), message));
            System.out.println("[CP → Kafka] Enviado evento: " + action + " | " + message);
        } catch (Exception e) {
            System.err.println("[CP] Error enviando evento Kafka: " + e.getMessage());
        }
    }

    private static class EventMessage {
        String id;
        String location;
        double price;
        String status;
        double consumption;
        double cost;
        String driverId;
        String action;

        EventMessage(CpData data, String action) {
            this.id = data.getId();
            this.location = data.getLocation();
            this.price = data.getPrice();
            this.status = data.getStatus();
            this.consumption = data.getConsumption();
            this.cost = data.getCost();
            this.driverId = data.getDriverId();
            this.action = action;
        }
    }
}
