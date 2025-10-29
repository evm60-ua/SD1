package es.ua.ev.central.ui;

import es.ua.ev.central.model.CentralData;
import com.google.gson.Gson;
import static spark.Spark.*;

import java.util.Collections;
import java.util.LinkedList;
import java.util.List;

/**
 * Interfaz HTTP de la Central EV.
 * Muestra los puntos de recarga y los mensajes del sistema en tiempo real.
 */
public class CentralHttpUi {

    private final int port;
    private final CentralData centralData;
    private final Gson gson;
    private final List<String> logs = Collections.synchronizedList(new LinkedList<>());

    public CentralHttpUi(int port, CentralData centralData) {
        this.port = port;
        this.centralData = centralData;
        this.gson = new Gson();
    }

    /** Permite registrar un mensaje que se mostrará en la interfaz. */
    public void addLog(String msg) {
        if (logs.size() > 50) logs.remove(0); // límite de 50 mensajes
        logs.add(msg);
    }

    public void start() {
        port(port);

        // Página principal
        get("/", (req, res) -> {
            res.type("text/html");
            return "<!DOCTYPE html>" +
                    "<html>" +
                    "<head>" +
                    "<meta charset='UTF-8'>" +
                    "<title>Central EV</title>" +
                    "<style>" +
                    "body { font-family: Arial; padding: 20px; background: #f8f9fa; }" +
                    "h1 { color: #333; }" +
                    ".cp { padding: 10px; margin: 5px; border-radius: 5px; color: white; font-weight: bold; }" +
                    ".activado { background-color: #4CAF50; }" +
                    ".parado { background-color: #ff9800; }" +
                    ".suministrando { background-color: #2196F3; }" +
                    ".averiado { background-color: #f44336; }" +
                    ".desconectado { background-color: #9e9e9e; }" +
                    "#logs { background: #000; color: #0f0; font-family: monospace; padding: 10px; margin-top: 20px; height: 250px; overflow-y: auto; border-radius: 5px; }" +
                    "</style>" +
                    "</head>" +
                    "<body>" +
                    "<h1>Monitoreo de Puntos de Recarga</h1>" +
                    "<div id='cps'></div>" +
                    "<h2>Mensajes del sistema</h2>" +
                    "<div id='logs'></div>" +
                    "<script>" +
                    "async function fetchData() {" +
                    "  const res = await fetch('/cps');" +
                    "  const cps = await res.json();" +
                    "  let html = '';" +
                    "  cps.forEach(cp => {" +
                    "    html += `<div class='cp ${cp.status}'>" +
                    "      <strong>${cp.id}</strong> - ${cp.location}<br>" +
                    "      Precio: €${cp.price}/Kwh<br>`;" +
                    "    if(cp.status === 'suministrando') {" +
                    "      html += `Consumo: ${cp.consumption} Kw<br>Importe: €${cp.cost}<br>Conductor: ${cp.driverId}<br>`;" +
                    "    } else if(cp.status === 'parado') {" +
                    "      html += `Estado: Out of Order<br>`;" +
                    "    }" +
                    "    html += `</div>`;" +
                    "  });" +
                    "  document.getElementById('cps').innerHTML = html;" +
                    "}" +

                    "async function fetchLogs() {" +
                    "  const res = await fetch('/logs');" +
                    "  const logs = await res.json();" +
                    "  document.getElementById('logs').innerHTML = logs.join('<br>');" +
                    "  const div = document.getElementById('logs');" +
                    "  div.scrollTop = div.scrollHeight;" + // scroll automático
                    "}" +

                    "fetchData();" +
                    "fetchLogs();" +
                    "setInterval(fetchData, 2000);" +
                    "setInterval(fetchLogs, 1500);" +
                    "</script>" +
                    "</body>" +
                    "</html>";
        });

        // Endpoint JSON de CPS
        get("/cps", (req, res) -> {
            res.type("application/json");
            return gson.toJson(centralData.getCps());
        });

        // Endpoint JSON de logs
        get("/logs", (req, res) -> {
            res.type("application/json");
            return gson.toJson(logs);
        });
    }
}
