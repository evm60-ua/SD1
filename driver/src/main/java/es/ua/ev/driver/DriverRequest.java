package es.ua.ev.driver;

public class DriverRequest {
    private String requestId;
    private String driverId;
    private String cpId;
    private int duration; // segundos
    private double kwh;

    public DriverRequest(String driverId, String cpId, int duration, double kwh) {
        this.driverId = driverId;
        this.cpId = cpId;
        this.duration = duration;
        this.kwh = kwh;
    }

    public String getRequestId() { return requestId; }
    public void setRequestId(String requestId) { this.requestId = requestId; }

    public String getDriverId() { return driverId; }
    public String getCpId() { return cpId; }
    public int getDuration() { return duration; }
    public double getKwh() { return kwh; }

    @Override
    public String toString() {
        return "DriverRequest{" +
                "driverId='" + driverId + '\'' +
                ", cpId='" + cpId + '\'' +
                ", duration=" + duration +
                ", kwh=" + kwh +
                '}';
    }
}
