package com.mycompany.lamportsimulation;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Server {
    private static final int PORT = 12345;
    private static final String STORAGE_DIR = "server_storage";

    // Lamport clock for server
    private static AtomicInteger clock = new AtomicInteger(0);

    public static void main(String[] args) throws IOException {
        // Create storage folder
        File dir = new File(STORAGE_DIR);
        if (!dir.exists()) dir.mkdir();

        ServerSocket serverSocket = new ServerSocket(PORT);
        System.out.println("Server running on port " + PORT);

        ExecutorService pool = Executors.newFixedThreadPool(10);

        while (true) {
            Socket client = serverSocket.accept();
            pool.execute(new ClientHandler(client));
        }
    }

    static class ClientHandler implements Runnable {
        private Socket client;

        public ClientHandler(Socket client) {
            this.client = client;
        }

        @Override
        public void run() {
            try (DataInputStream in = new DataInputStream(client.getInputStream());
                 DataOutputStream out = new DataOutputStream(client.getOutputStream())) {

                String command = in.readUTF(); // "UPLOAD" or "DOWNLOAD"
                String filename = in.readUTF();

                // Increment server clock
                int ts = clock.incrementAndGet();

                if (command.equalsIgnoreCase("UPLOAD")) {
                    long length = in.readLong();
                    File file = new File(STORAGE_DIR, filename);
                    try (FileOutputStream fos = new FileOutputStream(file)) {
                        byte[] buffer = new byte[4096];
                        long read = 0;
                        while (read < length) {
                            int r = in.read(buffer, 0, (int) Math.min(buffer.length, length - read));
                            fos.write(buffer, 0, r);
                            read += r;
                        }
                    }
                    System.out.println("Server LamportClock=" + ts + ": File " + filename + " uploaded by client");
                    out.writeUTF("UPLOAD SUCCESS (Server clock=" + ts + ")");

                } else if (command.equalsIgnoreCase("DOWNLOAD")) {
                    File file = new File(STORAGE_DIR, filename);
                    if (!file.exists()) {
                        out.writeUTF("ERROR: File not found");
                        return;
                    }
                    out.writeUTF("OK");
                    out.writeLong(file.length());
                    try (FileInputStream fis = new FileInputStream(file)) {
                        byte[] buffer = new byte[4096];
                        int r;
                        while ((r = fis.read(buffer)) != -1) {
                            out.write(buffer, 0, r);
                        }
                    }
                    System.out.println("Server LamportClock=" + ts + ": File " + filename + " downloaded by client");
                }

            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }
}
