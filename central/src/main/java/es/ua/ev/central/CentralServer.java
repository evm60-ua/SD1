package es.ua.ev.central;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;

public class CentralServer {

    public static void main(String[] args) throws IOException {
        int tcpPort = 5000;
        int httpPort = 8080;

        HttpServer httpServer = HttpServer.create(new InetSocketAddress(httpPort), 0);
        httpServer.createContext("/", new HttpHandler() {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                String response = "<h1>Central funcionando!</h1><p>Conexiones activas TCP: TODO</p>";
                exchange.getResponseHeaders().add("Content-Type", "text/html; charset=UTF-8");
                exchange.sendResponseHeaders(200, response.getBytes().length);
                OutputStream os = exchange.getResponseBody();
                os.write(response.getBytes());
                os.close();
            }
        });
        httpServer.setExecutor(Executors.newFixedThreadPool(4));
        httpServer.start();
        System.out.println("[CENTRAL] HTTP server corriendo en puerto " + httpPort);

        ServerSocket serverSocket = new ServerSocket(tcpPort);
        System.out.println("[CENTRAL] TCP server corriendo en puerto " + tcpPort);

        ExecutorService pool = Executors.newCachedThreadPool();

        while (true) {
            Socket client = serverSocket.accept();
            System.out.println("[CENTRAL] Nueva conexión TCP: " + client.getInetAddress());
            pool.submit(new SocketHandler(client));
        }
    }
}
