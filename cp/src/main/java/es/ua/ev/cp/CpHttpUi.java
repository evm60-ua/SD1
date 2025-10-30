package es.ua.ev.cp;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import es.ua.ev.cp.kafka.KafkaCpProducer;
import es.ua.ev.cp.model.CpData;

import static spark.Spark.*;

import java.io.*;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;

public class CpHttpUi {

    private final int port;
    private final List<CpData> cps = new ArrayList<>();
    private final KafkaCpProducer producer;
    private final Gson gson = new Gson();
    private final String jsonFile = "/app/data/cps.json"; // ruta en contenedor

    public CpHttpUi(int port, KafkaCpProducer producer) {
        this.port = port;
        this.producer = producer;
        loadCps();
        start(); // arrancar Spark
    }

    private void loadCps() {
        try {
            File file = new File(jsonFile);
            if (!file.exists()) {
                file.getParentFile().mkdirs();
                saveCps(); // crea un archivo vacío
                System.out.println("[CP UI] Archivo cps.json creado.");
            }

            try (Reader reader = new FileReader(jsonFile)) {
                Type listType = new TypeToken<List<CpData>>() {}.getType();
                List<CpData> list = gson.fromJson(reader, listType);
                if (list != null) cps.addAll(list);
                System.out.println("[CP UI] Se cargaron " + cps.size() + " CPs desde " + jsonFile);
            }
        } catch (Exception e) {
            System.err.println("[CP UI] Error cargando cps.json: " + e.getMessage());
        }
    }

    private void saveCps() {
        try (FileWriter writer = new FileWriter(jsonFile)) {
            gson.toJson(cps, writer);
        } catch (Exception e) {
            System.err.println("[CP UI] Error guardando cps.json: " + e.getMessage());
        }
    }

    private CpData findCp(String id) {
        for (CpData cp : cps) {
            if (cp.getId().equals(id)) return cp;
        }
        return null;
    }

    public void start() {
        port(port);

        // Página principal
        get("/", (req, res) -> {
            StringBuilder html = new StringBuilder();
            html.append("<html><head><title>Panel CP</title></head><body>");
            html.append("<h1>Panel de Control CP</h1>");

            // Tabla CPs existentes
            html.append("<h2>CPs registrados</h2>");
            html.append("<table border='1' cellpadding='5'><tr>")
                .append("<th>ID</th><th>Ubicación</th><th>Precio</th><th>Estado</th><th>Acciones</th></tr>");
            for (CpData cp : cps) {
                html.append("<tr>")
                    .append("<td>").append(cp.getId()).append("</td>")
                    .append("<td>").append(cp.getLocation()).append("</td>")
                    .append("<td>").append(cp.getPrice()).append("</td>")
                    .append("<td>").append(cp.getStatus()).append("</td>")
                    .append("<td>")
                    .append("<a href='/activate?id=").append(cp.getId()).append("'>Activar</a> | ")
                    .append("<a href='/stop?id=").append(cp.getId()).append("'>Parar</a> | ")
                    .append("<a href='/delete?id=").append(cp.getId()).append("'>Eliminar</a>")
                    .append("</td></tr>");
            }
            html.append("</table>");

            // Formulario para registrar nuevo CP
            html.append("<h2>Registrar nuevo CP</h2>")
                .append("<form action='/register' method='post'>")
                .append("ID: <input type='text' name='id' required><br>")
                .append("Ubicación: <input type='text' name='location' required><br>")
                .append("Precio: <input type='number' step='0.01' name='price' required><br>")
                .append("<input type='submit' value='Registrar'>")
                .append("</form>");

            html.append("</body></html>");
            return html.toString();
        });

        // Registrar nuevo CP
        post("/register", (req, res) -> {
            try {
                String id = req.queryParams("id");
                String location = req.queryParams("location");
                String priceStr = req.queryParams("price");

                if (id == null || location == null || priceStr == null) {
                    System.err.println("[CP UI] Error: parámetros faltantes en registro.");
                    res.status(400);
                    return "Error: parámetros faltantes.";
                }

                double price = Double.parseDouble(priceStr);

                CpData newCp = new CpData(id, location, price);
                cps.add(newCp);
                saveCps();
                producer.sendEvent(newCp, "REGISTER");

                System.out.println("[CP UI] Nuevo CP registrado: " + id);
                res.redirect("/");
                return null;
            } catch (Exception e) {
                System.err.println("[CP UI] Error registrando CP: " + e.getMessage());
                res.status(500);
                return "Error registrando CP";
            }
        });

        // Activar CP
        get("/activate", (req, res) -> {
            String id = req.queryParams("id");
            CpData cp = findCp(id);
            if (cp != null) {
                cp.setStatus("activado");
                saveCps();
                producer.sendEvent(cp, "ACTIVATE");
            }
            res.redirect("/");
            return null;
        });

        // Parar CP
        get("/stop", (req, res) -> {
            String id = req.queryParams("id");
            CpData cp = findCp(id);
            if (cp != null) {
                cp.setStatus("parado");
                saveCps();
                producer.sendEvent(cp, "STOP");
            }
            res.redirect("/");
            return null;
        });

        // Eliminar CP
        get("/delete", (req, res) -> {
            String id = req.queryParams("id");
            CpData cp = findCp(id);
            if (cp != null) {
                cps.remove(cp);
                saveCps();
                producer.sendEvent(cp, "DELETE");
            }
            res.redirect("/");
            return null;
        });

        System.out.println("[CP UI] Interfaz web iniciada en puerto " + port);
    }
}
