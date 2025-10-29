package es.ua.ev.central;

import es.ua.ev.central.kafka.KafkaConsumerManager;
import es.ua.ev.central.model.CentralData;
import es.ua.ev.central.ui.CentralHttpUi;

public class CentralServer {


    public static void main(String[] args) {
        // Cargar los datos centrales desde el JSON dentro del contenedor
        CentralData centralData = new CentralData("/app/data/cps.json");

        // Iniciar la interfaz web (puerto 8080)
        CentralHttpUi ui = new CentralHttpUi(8080, centralData);
        ui.start();

        centralData.setUi(ui);

        // Lanzar el consumidor Kafka (lee los eventos y los pasa a CentralData)
        KafkaConsumerManager consumer = new KafkaConsumerManager(
                "kafka:9092",   // broker Kafka
                "central-group",    // ID del grupo consumidor
                "ev-events",        // topic Kafka
                centralData,        // datos de la central
                ui                  // interfaz para mostrar logs
        );

        // Hilo para procesar los mensajes Kafka
        new Thread(consumer).start();

        // Mensaje inicial
        System.out.println("[CENTRAL] Servidor iniciado en http://localhost:8080/");
        ui.addLog("[CENTRAL] Servidor iniciado correctamente.");
    }
}
