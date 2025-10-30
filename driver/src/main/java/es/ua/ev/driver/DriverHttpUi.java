package es.ua.ev.driver;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import es.ua.ev.driver.model.CpData;
import static spark.Spark.*;

import java.io.FileReader;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;

public class DriverHttpUi {
    private final int port;
    private final String driverId;
    private final Driver driver;
    private final Gson gson = new Gson();
    private final String cpsFile = "/app/data/cps.json";

    public DriverHttpUi(int port, String driverId, Driver driver) {
        this.port = port;
        this.driverId = driverId;
        this.driver = driver;
        start();
    }

    public void start() {
        port(port);

        get("/", (req, res) -> {
            StringBuilder html = new StringBuilder();
            html.append("<html><head><title>EV Driver</title></head><body>");
            html.append("<h1>Panel del Conductor ").append(driverId).append("</h1>");
            html.append("<h2>CPs disponibles</h2>");

            List<CpData> cps = loadCps();
            if (cps.isEmpty()) {
                html.append("<p>No hay CPs disponibles.</p>");
            } else {
                html.append("<table border='1' cellpadding='5'><tr>")
                    .append("<th>ID</th><th>Ubicación</th><th>Precio</th><th>Estado</th><th>Acción</th></tr>");
                for (CpData cp : cps) {
                    if (!"desconectado".equalsIgnoreCase(cp.getStatus())) {
                        html.append("<tr>")
                            .append("<td>").append(cp.getId()).append("</td>")
                            .append("<td>").append(cp.getLocation()).append("</td>")
                            .append("<td>").append(cp.getPrice()).append("</td>")
                            .append("<td>").append(cp.getStatus()).append("</td>")
                            .append("<td>")
                            .append("<form action='/request' method='post'>")
                            .append("<input type='hidden' name='cpId' value='").append(cp.getId()).append("'>")
                            .append("Duración (s): <input type='number' name='duration' min='1' max='60' value='5'> ")
                            .append("kWh: <input type='number' name='kwh' step='0.1' value='2'> ")
                            .append("<input type='submit' value='Solicitar carga'>")
                            .append("</form>")
                            .append("</td></tr>");
                    }
                }
                html.append("</table>");
            }

            html.append("</body></html>");
            return html.toString();
        });

        post("/request", (req, res) -> {
            String cpId = req.queryParams("cpId");
            int duration = Integer.parseInt(req.queryParams("duration"));
            double kwh = Double.parseDouble(req.queryParams("kwh"));

            DriverRequest request = new DriverRequest(driverId, cpId, duration, kwh);
            driver.sendManualRequest(request);

            res.redirect("/");
            return null;
        });

        System.out.println("[DRIVER UI] Iniciado en http://localhost:" + port);
    }

    private List<CpData> loadCps() {
        try (FileReader reader = new FileReader(cpsFile)) {
            Type listType = new TypeToken<List<CpData>>() {}.getType();
            List<CpData> cps = gson.fromJson(reader, listType);
            return cps != null ? cps : new ArrayList<>();
        } catch (Exception e) {
            System.err.println("[DRIVER UI] No se pudo leer " + cpsFile + ": " + e.getMessage());
            return new ArrayList<>();
        }
    }
}

