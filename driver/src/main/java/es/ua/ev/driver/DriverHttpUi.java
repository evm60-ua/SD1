package es.ua.ev.driver;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import es.ua.ev.driver.kafka.DriverKafkaProducer;
import es.ua.ev.driver.model.CpData;

import static spark.Spark.*;

import java.io.FileReader;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;

public class DriverHttpUi {

    private final String jsonFile = "/app/data/cps.json";
    private final Gson gson = new Gson();
    private Driver driver;
    private final DriverKafkaProducer producer;
    private List<CpData> cps = new ArrayList<>();

    private CpData lastTicketCp = null;
    private double lastTicketImporte = 0;
    private long lastTicketTimestamp = 0;

    public DriverHttpUi(String bootstrap, String initialDriverId) {
        this.driver = new Driver(initialDriverId);
        this.producer = new DriverKafkaProducer(bootstrap);
        loadCps();
    }

    private void loadCps() {
        try (FileReader reader = new FileReader(jsonFile)) {
            Type listType = new TypeToken<List<CpData>>() {}.getType();
            cps = gson.fromJson(reader, listType);
        } catch (Exception e) {
            System.err.println("[DRIVER UI] Error cargando cps.json: " + e.getMessage());
        }
    }

    public void start(int port) {
        port(port);

        // Página principal
        get("/", (req, res) -> {
            StringBuilder html = new StringBuilder();
            html.append("<html><head><title>EV Driver</title>");

            // 🔥 AUTO-REFRESH de tabla y ticket sin recargar la página completa
            html.append("""
                <script>
                function refreshTable() {
                    fetch('/data')
                        .then(r => r.text())
                        .then(html => { document.getElementById('tablaCP').innerHTML = html; });
                }

                function refreshTicket() {
                    fetch('/ticket')
                        .then(r => r.text())
                        .then(html => { document.getElementById('ticketContainer').innerHTML = html; });
                }

                setInterval(() => {
                    refreshTable();
                    refreshTicket();
                }, 1000);
                </script>
            """);

            html.append("</head><body>");

            // Cambiar driver
            html.append("<form method='get' action='/changeDriver'>")
                .append("Driver actual: <input type='text' name='driverId' value='").append(driver.getId()).append("' required>")
                .append("<input type='submit' value='Cambiar'>")
                .append("</form>");

            html.append("<h1>EV Driver</h1>");
            html.append("<h3>Driver actual: ").append(driver.getId()).append("</h3>");

            // Tabla dinámica
            html.append("<div id='tablaCP'>")
                .append(renderTable())
                .append("</div>");

            // Ticket dinámico
            html.append("<div id='ticketContainer'></div>");

            html.append("</body></html>");
            return html.toString();
        });

        // ✅ Endpoint que devuelve la tabla
        get("/data", (req, res) -> {
            loadCps();
            return renderTable();
        });

        // ✅ Endpoint que devuelve el ticket y lo oculta tras 5s
        get("/ticket", (req, res) -> {

            if (lastTicketCp == null) return "";

            long elapsed = System.currentTimeMillis() - lastTicketTimestamp;
            if (elapsed > 5000) {
                lastTicketCp = null;
                return "";
            }

            return """
                <div id='ticketBox' style='border:1px solid black;padding:10px;width:300px;margin-top:15px;'>
                    <h3>Ticket de carga</h3>
                    <b>CP:</b> """ + lastTicketCp.getId() + "<br>" +
                    "<b>Ubicación:</b> " + lastTicketCp.getLocation() + "<br>" +
                    "<b>Importe:</b> " + String.format("%.2f", lastTicketImporte) + "<br>" +
                """
                </div>
                <script>
                    setTimeout(() => {
                        let t = document.getElementById('ticketBox');
                        if (t) t.style.display = 'none';
                    }, 5000);
                </script>
                """;
        });

        // ✅ Solicitar carga
        get("/charge", (req, res) -> {
            loadCps();
            String cpId = req.queryParams("id");

            CpData cp = cps.stream()
                    .filter(c -> c.getId().equals(cpId))
                    .findFirst().orElse(null);

            if (cp == null) {
                res.status(404);
                return "CP no encontrado";
            }

            if (!cp.getDriverId().equals("-") && !cp.getDriverId().equals(driver.getId())) {
                res.status(400);
                return "CP ocupado";
            }

            // Enviar evento de inicio
            producer.requestCharge(cp, driver.getId());

            // Hilo para finalizar carga y generar ticket
            new Thread(() -> {
                try { Thread.sleep(4000); } catch (Exception ignored) {}
                producer.stopCharge(cp);

                lastTicketCp = cp;
                lastTicketImporte = cp.getPrice() * 4;
                lastTicketTimestamp = System.currentTimeMillis();
            }).start();

            res.redirect("/");
            return null;
        });

        // ✅ Cambiar driver
        get("/changeDriver", (req, res) -> {
            String newDriverId = req.queryParams("driverId");
            if (newDriverId != null && !newDriverId.isEmpty()) {
                driver.setId(newDriverId);
            }
            res.redirect("/");
            return null;
        });

        System.out.println("[DRIVER UI] Interfaz iniciada en puerto " + port);
    }

    // ✅ Renderizado de tabla
    private String renderTable() {
        StringBuilder html = new StringBuilder();

        html.append("<h2>Puntos disponibles</h2>")
            .append("<table border='1'><tr>")
            .append("<th>ID</th><th>Ubicación</th><th>Precio</th><th>Importe</th><th>Acción</th></tr>");

        for (CpData cp : cps) {

            boolean disponible =
                    cp.getStatus().equals("activado") &&
                    (cp.getDriverId().equals("-") || cp.getDriverId().isEmpty());

            if (!disponible && !cp.getDriverId().equals(driver.getId())) continue;

            double importe = cp.getDriverId().equals(driver.getId()) ? cp.getPrice() * 4 : 0;

            html.append("<tr>")
                .append("<td>").append(cp.getId()).append("</td>")
                .append("<td>").append(cp.getLocation()).append("</td>")
                .append("<td>").append(cp.getPrice()).append("</td>")
                .append("<td>").append(String.format("%.2f", importe)).append("</td>");

            if (cp.getDriverId().equals(driver.getId())) {
                html.append("<td>En carga...</td>");
            } else {
                html.append("<td><a href='/charge?id=").append(cp.getId())
                        .append("'>Solicitar</a></td>");
            }

            html.append("</tr>");
        }

        html.append("</table>");
        return html.toString();
    }
}
