package com.mycompany.lamportsimulation;

import java.io.*;
import java.net.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Client {
    private static AtomicInteger clock = new AtomicInteger(0); // Lamport clock for client

    public static void main(String[] args) throws IOException {
        // Example with 2 clients uploading/downloading
        new Thread(() -> runClient("client1.txt")).start();
        new Thread(() -> runClient("client2.txt")).start();
    }

    private static void runClient(String filename) {
        try {
            Socket socket = new Socket("localhost", 12345);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());

            // Increment client clock for this event
            int ts = clock.incrementAndGet();

            // Upload
            File file = new File(filename);
            if (!file.exists()) {
                try (FileWriter fw = new FileWriter(file)) {
                    fw.write("This is " + filename);
                }
            }

            out.writeUTF("UPLOAD");
            out.writeUTF(filename);
            out.writeLong(file.length());
            try (FileInputStream fis = new FileInputStream(file)) {
                byte[] buffer = new byte[4096];
                int r;
                while ((r = fis.read(buffer)) != -1) {
                    out.write(buffer, 0, r);
                }
            }
            System.out.println("Client LamportClock=" + ts + ": Uploaded " + filename);
            System.out.println("Server response: " + in.readUTF());

            // Optionally download the file back
            ts = clock.incrementAndGet();
            out.writeUTF("DOWNLOAD");
            out.writeUTF(filename);
            String response = in.readUTF();
            if (response.equals("OK")) {
                long length = in.readLong();
                File outFile = new File("download_" + filename);
                try (FileOutputStream fos = new FileOutputStream(outFile)) {
                    byte[] buffer = new byte[4096];
                    long read = 0;
                    while (read < length) {
                        int n = in.read(buffer, 0, (int) Math.min(buffer.length, length - read));
                        fos.write(buffer, 0, n);
                        read += n;
                    }
                }
                System.out.println("Client LamportClock=" + ts + ": Downloaded " + filename);
            } else {
                System.out.println("Client LamportClock=" + ts + ": " + response);
            }

            socket.close();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
