package es.ua.ev.driver.kafka;

import com.google.gson.Gson;
import es.ua.ev.driver.model.CpData;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;

public class DriverKafkaProducer {

    private final KafkaProducer<String, String> producer;
    private final Gson gson = new Gson();
    private final String topic = "ev-events";

    public DriverKafkaProducer(String bootstrapServers) {

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        producer = new KafkaProducer<>(props);
    }

    public void requestCharge(CpData cp, String driverId) {

        cp.setDriverId(driverId);
        cp.setStatus("suministrando");
        cp.setConsumption(0);
        cp.setCost(0);

        // Enviar primer evento
        sendEvent(cp, "REQUEST");

        // Hilo para simular consumo y coste dinámico durante 4 segundos
        new Thread(() -> {
            int duracionSegundos = 4; // duración de la carga
            for (int i = 1; i <= duracionSegundos; i++) {
                try { Thread.sleep(1000); } catch (InterruptedException ignored) {}
                cp.setConsumption(i);             // incremento de consumo
                cp.setCost(cp.getPrice() * i);    // coste = precio * segundos
                sendEvent(cp, "CHARGING");       // envío a central cada segundo
            }
            stopCharge(cp); // finalizar carga
        }).start();
    }

    public void stopCharge(CpData cp) {
        cp.setDriverId("-");
        cp.setStatus("parado");
        sendEvent(cp, "STOP");
    }

    public void sendEvent(CpData cp, String action) {
        try {
            EventMessage msg = new EventMessage(cp, action);
            String json = gson.toJson(msg);
            producer.send(new ProducerRecord<>(topic, cp.getId(), json));
            System.out.println("[DRIVER → Kafka] Evento enviado: " + action + " | " + json);
        } catch (Exception e) {
            System.err.println("[DRIVER] Error enviando evento Kafka: " + e.getMessage());
        }
    }

    // Clase interna para el mensaje
    private static class EventMessage {
        String id;
        String location;
        double price;
        String status;
        double consumption;
        double cost;
        String driverId;
        String action;

        EventMessage(CpData cp, String action) {
            this.id = cp.getId();
            this.location = cp.getLocation();
            this.price = cp.getPrice();
            this.status = cp.getStatus();
            this.consumption = cp.getConsumption();
            this.cost = cp.getCost();
            this.driverId = cp.getDriverId();
            this.action = action;
        }
    }
}
