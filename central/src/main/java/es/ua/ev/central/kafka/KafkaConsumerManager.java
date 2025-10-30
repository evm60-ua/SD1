package es.ua.ev.central.kafka;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import es.ua.ev.central.model.CentralData;
import es.ua.ev.central.ui.CentralHttpUi;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class KafkaConsumerManager implements Runnable {

    private final KafkaConsumer<String, String> consumer;
    private final CentralData centralData;
    private final CentralHttpUi ui;
    private final Gson gson = new Gson();

    public KafkaConsumerManager(String bootstrapServers, String groupId, String topic,
                                CentralData centralData, CentralHttpUi ui) {
        this.centralData = centralData;
        this.ui = ui;

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", groupId);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
    }

    @Override
    public void run() {
        try {
            ui.addLog("[CENTRAL] Esperando mensajes Kafka...");
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    processMessage(record.value());
                }
            }
        } finally {
            consumer.close();
        }
    }

    private void processMessage(String msg) {
        try {
            JsonObject json = gson.fromJson(msg, JsonObject.class);

            String cpId = json.get("id").getAsString();
            String status = json.get("status").getAsString();
            double consumption = json.get("consumption").getAsDouble();
            double cost = json.get("cost").getAsDouble();
            String driverId = json.get("driverId").getAsString();

            centralData.processEvent(cpId, status, consumption, cost, driverId);

            String log = "[CENTRAL] Evento procesado: CP=" + cpId +
                    " | Estado=" + status +
                    " | Consumo=" + consumption +
                    " | Coste=" + cost +
                    " | Conductor=" + driverId;

            System.out.println(log);
            ui.addLog(log);
        } catch (Exception e) {
            String err = "[CENTRAL] Error procesando evento: " + e.getMessage();
            System.err.println(err);
            ui.addLog(err);
        }
    }
}
