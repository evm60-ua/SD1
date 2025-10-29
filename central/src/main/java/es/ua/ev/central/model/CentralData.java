package es.ua.ev.central.model;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import es.ua.ev.central.ui.CentralHttpUi;

import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.lang.reflect.Type;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class CentralData {

    private final Path dataPath;
    private final CopyOnWriteArrayList<ChargingPoint> cps;
    private final Gson gson;
    private CentralHttpUi ui;  // Añadido para logs en la UI

    public CentralData(String dataFilePath) {
        this.dataPath = Path.of(dataFilePath);
        this.gson = new Gson();
        this.cps = new CopyOnWriteArrayList<>();

        loadCps();
        startAutoReload();
    }

    /** Asocia la UI para poder mostrar los logs */
    public void setUi(CentralHttpUi ui) {
        this.ui = ui;
    }

    /** Método auxiliar para mostrar mensajes tanto en terminal como en la UI */
    private void log(String msg) {
        System.out.println(msg);
        if (ui != null) {
            ui.addLog(msg);
        }
    }

    /** Recarga el JSON del disco */
    public synchronized void loadCps() {
        try (FileReader reader = new FileReader(dataPath.toFile())) {
            Type listType = new TypeToken<List<ChargingPoint>>() {}.getType();
            List<ChargingPoint> loaded = gson.fromJson(reader, listType);
            cps.clear();
            cps.addAll(loaded);
            log("[CENTRAL] Datos cargados (" + cps.size() + " CPs)");
        } catch (IOException e) {
            log("[CENTRAL] Error leyendo cps.json: " + e.getMessage());
        }
    }

    /** Guarda los datos actuales al JSON */
    public synchronized void saveCps() {
        try (FileWriter writer = new FileWriter(dataPath.toFile())) {
            gson.toJson(cps, writer);
            log("[CENTRAL] cps.json guardado correctamente");
        } catch (IOException e) {
            log("[CENTRAL] Error guardando cps.json: " + e.getMessage());
        }
    }

    /** Devuelve la lista actual (para la UI o API REST) */
    public List<ChargingPoint> getCps() {
        return Collections.unmodifiableList(cps);
    }

    /** Actualiza un CP concreto a partir de un evento (Kafka o socket) */
    public synchronized void processEvent(String id, String status, double consumption, double cost, String driverId) {
        for (ChargingPoint cp : cps) {
            if (cp.getId().equals(id)) {
                cp.setStatus(status);
                cp.setConsumption(consumption);
                cp.setCost(cost);
                cp.setDriverId(driverId);
                saveCps();
                log("[CENTRAL] Evento procesado CP " + id);
                return;
            }
        }
        log("[CENTRAL] No se encontró el CP con id: " + id);
    }

    /** Hilo que recarga automáticamente el JSON del disco cada 2s */
    private void startAutoReload() {
        new Thread(() -> {
            try {
                long lastModified = Files.getLastModifiedTime(dataPath).toMillis();
                while (true) {
                    Thread.sleep(2000);
                    long currentModified = Files.getLastModifiedTime(dataPath).toMillis();
                    if (currentModified > lastModified) {
                        lastModified = currentModified;
                        loadCps();
                    }
                }
            } catch (Exception e) {
                log("[CENTRAL] Error en auto-reload: " + e.getMessage());
            }
        }, "CentralDataReloadThread").start();
    }
}
