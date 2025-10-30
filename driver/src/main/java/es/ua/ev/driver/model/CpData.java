package es.ua.ev.driver.model;

public class CpData {
    private String id;
    private String location;
    private double price;
    private String status;
    private boolean available;

    public CpData() {
    }

    public CpData(String id, String location, double price, String status, boolean available) {
        this.id = id;
        this.location = location;
        this.price = price;
        this.status = status;
        this.available = available;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getLocation() {
        return location;
    }

    public void setLocation(String location) {
        this.location = location;
    }

    public double getPrice() {
        return price;
    }

    public void setPrice(double price) {
        this.price = price;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public boolean isAvailable() {
        return available;
    }

    public void setAvailable(boolean available) {
        this.available = available;
    }

    @Override
    public String toString() {
        return "CpData{" +
                "id='" + id + '\'' +
                ", location='" + location + '\'' +
                ", price=" + price +
                ", status='" + status + '\'' +
                ", available=" + available +
                '}';
    }
}
