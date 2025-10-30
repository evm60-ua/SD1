package es.ua.ev.cp.model;

public class CpData {
    private String id;
    private String location;
    private double price;
    private String status;
    private double consumption;
    private double cost;
    private String driverId;

    public CpData(String id, String location, double price) {
        this.id = id;
        this.location = location;
        this.price = price;
        this.status = "desconectado";
        this.consumption = 0;
        this.cost = 0;
        this.driverId = "-";
    }

    public CpData() {} // Necesario para Gson

    // Getters y setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getLocation() { return location; }
    public void setLocation(String location) { this.location = location; }

    public double getPrice() { return price; }
    public void setPrice(double price) { this.price = price; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public double getConsumption() { return consumption; }
    public void setConsumption(double consumption) { this.consumption = consumption; }

    public double getCost() { return cost; }
    public void setCost(double cost) { this.cost = cost; }

    public String getDriverId() { return driverId; }
    public void setDriverId(String driverId) { this.driverId = driverId; }

    @Override
    public String toString() {
        return "CpData{" +
                "id='" + id + '\'' +
                ", location='" + location + '\'' +
                ", price=" + price +
                ", status='" + status + '\'' +
                ", consumption=" + consumption +
                ", cost=" + cost +
                ", driverId='" + driverId + '\'' +
                '}';
    }
}
