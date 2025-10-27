package es.ua.ev.cp;

import java.io.PrintWriter;
import java.net.Socket;

public class SocketClient {

    private Socket socket;
    private PrintWriter out;

    public SocketClient(String ip, int port) throws Exception {
        socket = new Socket(ip, port);
        out = new PrintWriter(socket.getOutputStream(), true);
    }

    public void sendMessage(String msg) {
        out.println(msg);
    }

    public void close() throws Exception {
        out.close();
        socket.close();
    }
}

