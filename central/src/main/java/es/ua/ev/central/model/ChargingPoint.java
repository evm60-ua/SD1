package es.ua.ev.central.model;

public class ChargingPoint {
    private String id;
    private String location;
    private double price;
    private String status;
    private double consumption;
    private double cost;
    private String driverId;

    public String getId() { return id; }
    public String getLocation() { return location; }
    public double getPrice() { return price; }
    public String getStatus() { return status; }
    public double getConsumption() { return consumption; }
    public double getCost() { return cost; }
    public String getDriverId() { return driverId; }

    public void setStatus(String status) { this.status = status; }
    public void setConsumption(double consumption) { this.consumption = consumption; }
    public void setCost(double cost) { this.cost = cost; }
    public void setDriverId(String driverId) { this.driverId = driverId; }
}
