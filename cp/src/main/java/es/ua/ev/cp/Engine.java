package es.ua.ev.cp;

import java.io.IOException;
import java.net.Socket;

public class Engine {

    public static void main(String[] args) {
        if (args.length < 3) {
            System.out.println("Uso: java Engine <central_ip> <central_port> <cp_id>");
            return;
        }

        String centralIp = args[0];
        int centralPort = Integer.parseInt(args[1]);
        String cpId = args[2];

        System.out.println("[CP] Iniciando CP " + cpId + " conectando a " + centralIp + ":" + centralPort);

        try {
            Socket socket = new Socket(centralIp, centralPort);
            System.out.println("[CP] Conexión establecida con Central");
            // Aquí podrías iniciar Monitor o enviar/recibir mensajes
        } catch (IOException e) {
            System.err.println("[CP] Error al conectar con Central: " + e.getMessage());
        }
    }
}
