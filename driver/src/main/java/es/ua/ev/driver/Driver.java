package es.ua.ev.driver;

import com.google.gson.Gson;
import java.util.UUID;

public class Driver {
    private final String bootstrapServer;
    private final String driverId;
    private final Gson gson = new Gson();

    public Driver(String bootstrapServer, String driverId) {
        this.bootstrapServer = bootstrapServer;
        this.driverId = driverId;
    }

    public void sendManualRequest(DriverRequest req) {
        req.setRequestId(UUID.randomUUID().toString());
        System.out.println("[DRIVER] Enviando solicitud manual a CENTRAL: " + gson.toJson(req));
        simulateCharge(req);
    }

    private void simulateCharge(DriverRequest req) {
        System.out.println("[DRIVER] Iniciando carga en " + req.getCpId() +
                " durante " + req.getDuration() + "s (" + req.getKwh() + " kWh)");
        try {
            Thread.sleep(req.getDuration() * 1000L);
        } catch (InterruptedException ignored) {}
        System.out.println("[DRIVER] Carga completada en " + req.getCpId());
    }

    public void runAllRequests() {
        System.out.println("[DRIVER] Sin fichero de peticiones configurado. Solo interfaz web activa.");
    }
}
