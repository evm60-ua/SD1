package es.ua.ev.central;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class CentralLogger {
    private static final List<OutputStream> clients = new CopyOnWriteArrayList<>();

    public static void addClient(OutputStream os) {
        clients.add(os);
        send("Cliente conectado al flujo de eventos.", os);
    }

    public static void send(String msg) {
        for (OutputStream os : clients) {
            send(msg, os);
        }
    }

    private static void send(String msg, OutputStream os) {
        try {
            os.write(("data: " + msg + "\n\n").getBytes());
            os.flush();
        } catch (IOException e) {
            clients.remove(os);
        }
    }
}
