package es.ua.ev.driver;

public class Main {
    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Uso: java -jar driver.jar <bootstrap-server> <driver-id>");
            System.exit(1);
        }

        String bootstrap = args[0];
        String driverId = args[1];

        Driver driver = new Driver(bootstrap, driverId);
        new DriverHttpUi(8082, driverId, driver);

        driver.runAllRequests();
    }
}
