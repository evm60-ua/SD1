package es.ua.ev.central;

import es.ua.ev.central.model.CentralData;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class SocketHandler implements Runnable {

    private final Socket client;
    private final CentralData centralData;

    public SocketHandler(Socket client, CentralData centralData) {
        this.client = client;
        this.centralData = centralData;
    }

    @Override
    public void run() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(client.getInputStream()));
             PrintWriter out = new PrintWriter(client.getOutputStream(), true)) {

            String line;
            while ((line = in.readLine()) != null) {
                // Se espera formato: cpId,status,consumption,cost,driverId
                String[] parts = line.split(",");
                if (parts.length >= 5) {
                    String cpId = parts[0];
                    String status = parts[1];
                    double consumption = Double.parseDouble(parts[2]);
                    double cost = Double.parseDouble(parts[3]);
                    String driverId = parts[4];

                    centralData.processEvent(cpId, status, consumption, cost, driverId);
                    out.println("OK");
                } else {
                    out.println("ERROR formato");
                }
            }

        } catch (Exception e) {
            System.err.println("[CENTRAL] Error SocketHandler: " + e.getMessage());
        }
    }
}
