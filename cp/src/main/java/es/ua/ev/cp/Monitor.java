package es.ua.ev.cp;

public class Monitor implements Runnable {

    private String cpId;

    public Monitor(String cpId) {
        this.cpId = cpId;
    }

    @Override
    public void run() {
        while (true) {
            System.out.println("[CP] Monitorizando CP " + cpId);
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
