import java.io.*;
import java.net.*;
import java.util.*;

public class DataServer {

    private boolean isPrimary;
    private int myPort;
    private int primaryPort;
    private volatile int value = 0;

    private final List<Integer> backupPorts =
            Collections.synchronizedList(new ArrayList<>());

    public static void main(String[] args) {
        if (args.length != 1 && args.length != 2) {
            System.out.println("Usage:");
            System.out.println("Primary: java DataServer <PrimaryPort>");
            System.out.println("Backup : java DataServer <BackupPort> <PrimaryPort>");
            return;
        }

        try {
            DataServer server = new DataServer();

            if (args.length == 1) {
                server.isPrimary = true;
                server.myPort = Integer.parseInt(args[0]);
                server.runPrimary();
            } else {
                server.isPrimary = false;
                server.myPort = Integer.parseInt(args[0]);
                server.primaryPort = Integer.parseInt(args[1]);
                server.runBackup();
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void runPrimary() throws IOException {
        System.out.println("I am the primary!");
        try (ServerSocket serverSocket = new ServerSocket(myPort)) {
            System.out.println("Data Server is listening on port " + myPort);

            while (true) {
                Socket socket = serverSocket.accept();
                handleConnection(socket);
            }
        }
    }

    private void runBackup() throws IOException {
        System.out.println("I am a backup with port: " + myPort);
        System.out.println("Primary port: " + primaryPort);

        String joinReq = "JOIN:" + myPort;
        String joinResp = sendRequestTo(primaryPort, joinReq);

        System.out.println("Just send out: " + joinReq + " to port: " + primaryPort);
        System.out.println("Got response: " + joinResp);

        try (ServerSocket serverSocket = new ServerSocket(myPort)) {
            System.out.println("Data Server is listening on port " + myPort);

            while (true) {
                Socket socket = serverSocket.accept();
                handleConnection(socket);
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream()), true)
        ) {
            String request = in.readLine();
            if (request == null) return;

            String response = processRequest(request.trim());
            if (response != null) out.println(response);

        } catch (IOException ignored) {
        } finally {
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    private String processRequest(String req) {

        if (req.equals("READ")) {
            return "COMPLETE_READ:" + value;
        }

        if (req.startsWith("WRITE:")) {
            int newVal = Integer.parseInt(req.substring(6));
            if (isPrimary) {
                return handlePrimaryWrite(newVal);
            } else {
                return handleBackupWrite(newVal);
            }
        }

        if (req.startsWith("JOIN:")) {
            int backupPort = Integer.parseInt(req.substring(5));
            backupPorts.add(backupPort);
            return "COMPLETE_JOIN";
        }

        if (req.startsWith("UPDATE:")) {
            int newVal = Integer.parseInt(req.substring(7));

            if (isPrimary) {
                return handlePrimaryUpdate(newVal);
            } else {
                value = newVal;
                return "COMPLETE_UPDATE";
            }
        }

        return "ERROR";
    }

    private synchronized String handlePrimaryWrite(int newVal) {
        value = newVal;
        for (int port : backupPorts) {
            sendRequestTo(port, "UPDATE:" + newVal);
        }
        return "COMPLET_WRITE";
    }

    private synchronized String handleBackupWrite(int newVal) {
        sendRequestTo(primaryPort, "UPDATE:" + newVal);
        return "COMPLET_WRITE";
    }

    private synchronized String handlePrimaryUpdate(int newVal) {
        value = newVal;
        for (int port : backupPorts) {
            sendRequestTo(port, "UPDATE:" + newVal);
        }
        return "COMPLETE_UPDATE";
    }

    private String sendRequestTo(int port, String request) {
        try (
            Socket socket = new Socket("localhost", port);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream()), true)
        ) {
            out.println(request);
            return in.readLine();
        } catch (IOException e) {
            return "ERROR";
        }
    }
}
