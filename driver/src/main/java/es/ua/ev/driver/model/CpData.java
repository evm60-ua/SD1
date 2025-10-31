package es.ua.ev.driver.model;

public class CpData {

    private String id;
    private String location;
    private double price;
    private String status;
    private double consumption;
    private double cost;
    private String driverId;

    public CpData(String id, String location, double price, String status,
                  double consumption, double cost, String driverId) {

        this.id = id;
        this.location = location;
        this.price = price;
        this.status = status;
        this.consumption = consumption;
        this.cost = cost;
        this.driverId = driverId;
    }

    public String getId() { return id; }
    public String getLocation() { return location; }
    public double getPrice() { return price; }
    public String getStatus() { return status; }
    public double getConsumption() { return consumption; }
    public double getCost() { return cost; }
    public String getDriverId() { return driverId; }

    public void setStatus(String status) { this.status = status; }
    public void setDriverId(String driverId) { this.driverId = driverId; }
    public void setCost(double cost) { this.cost = cost; }
    public void setConsumption(double consumption) { this.consumption = consumption; }
}
