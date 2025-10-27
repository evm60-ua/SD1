package es.ua.ev.central;

import java.io.*;
import java.net.Socket;

public class SocketHandler implements Runnable {
    private final Socket client;

    public SocketHandler(Socket client) {
        this.client = client;
    }

    @Override
    public void run() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(client.getInputStream()));
             PrintWriter out = new PrintWriter(client.getOutputStream(), true)) {
            String line;
            while ((line = in.readLine()) != null) {
                System.out.println("[CENTRAL] Mensaje recibido: " + line);
                out.println("ACK: " + line);
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
