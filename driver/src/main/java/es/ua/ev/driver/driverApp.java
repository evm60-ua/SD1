package es.ua.ev.driver;

import java.io.IOException;
import java.net.Socket;

public class DriverApp {

    public static void main(String[] args) {
        if (args.length < 3) {
            System.out.println("Uso: java DriverApp <central_ip> <central_port> <driver_id>");
            return;
        }

        String centralIp = args[0];
        int centralPort = Integer.parseInt(args[1]);
        String driverId = args[2];

        System.out.println("[DRIVER] Iniciando Driver " + driverId + " conectando a " + centralIp + ":" + centralPort);

        try {
            Socket socket = new Socket(centralIp, centralPort);
            System.out.println("[DRIVER] Conexión establecida con Central");
            // Aquí se podrían enviar datos de disponibilidad, reservas, etc.
        } catch (IOException e) {
            System.err.println("[DRIVER] Error al conectar con Central: " + e.getMessage());
        }
    }
}
