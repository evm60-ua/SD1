package es.ua.ev.cp;

import es.ua.ev.cp.kafka.KafkaCpProducer;

public class Main {
    public static void main(String[] args) {
        KafkaCpProducer producer = new KafkaCpProducer("kafka:9092", "ev-events");
        CpHttpUi ui = new CpHttpUi(8081, producer);
        ui.start();
        System.out.println("Panel web activo en http://localhost:8081");
    }
}

