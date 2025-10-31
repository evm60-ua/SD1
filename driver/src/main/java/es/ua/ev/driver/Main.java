package es.ua.ev.driver;

public class Main {
    public static void main(String[] args) {

        if (args.length < 3) {
            System.err.println("Uso: java -jar driver.jar <bootstrap> <driverId> <port>");
            System.exit(1);
        }

        String bootstrap = args[0];
        String driverId = args[1];
        int port = Integer.parseInt(args[2]);

        DriverHttpUi ui = new DriverHttpUi(bootstrap, driverId);
        ui.start(port);
    }
}
