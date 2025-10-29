package es.ua.ev.central.model;

public class CP {
    private String id;
    private String ubicacion;
    private double precio;
    private String estado; // disponible, suministrando, parado, averiado, desconectado
    private double consumo;
    private double importe;
    private String driver;

    public CP() {}

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getUbicacion() { return ubicacion; }
    public void setUbicacion(String ubicacion) { this.ubicacion = ubicacion; }

    public double getPrecio() { return precio; }
    public void setPrecio(double precio) { this.precio = precio; }

    public String getEstado() { return estado; }
    public void setEstado(String estado) { this.estado = estado; }

    public double getConsumo() { return consumo; }
    public void setConsumo(double consumo) { this.consumo = consumo; }

    public double getImporte() { return importe; }
    public void setImporte(double importe) { this.importe = importe; }

    public String getDriver() { return driver; }
    public void setDriver(String driver) { this.driver = driver; }
}
