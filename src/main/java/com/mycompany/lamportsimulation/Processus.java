/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package com.mycompany.lamportsimulation;
import java.io.*;
import java.net.*;
import java.util.*;
/**
 *
 * @author amel
 */

class Processus extends Thread {
    int id;
    int Hi = 0; 
    int port;
    List<Event> log = new ArrayList<>();
    Map<Integer, Integer> otherPorts;

    Processus(int id, int port, Map<Integer, Integer> otherPorts) {
        this.id = id;
        this.port = port;
        this.otherPorts = otherPorts;
    }

    void internalEvent() {
        Hi++;
        Event e = new Event(id, "internal", "", new Horloge(id, Hi));
        log.add(e);
        System.out.println(e);
    }

    void sendMessage(int destId, String content) {
        Hi++;
        Horloge ts = new Horloge(id, Hi);
        try {
            Socket socket = new Socket("localhost", otherPorts.get(destId));
            ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
            out.writeObject(new Message(content, ts, id));
            out.close();
            socket.close();
        } catch (Exception e) {
            e.printStackTrace();
        }
        Event e = new Event(id, "send", content, ts);
        log.add(e);
        System.out.println(e);
    }

    void startServer() {
        new Thread(() -> {
            try (ServerSocket server = new ServerSocket(port)) {
                while (true) {
                    Socket client = server.accept();
                    ObjectInputStream in = new ObjectInputStream(client.getInputStream());
                    Message msg = (Message) in.readObject();
                    Hi = Math.max(Hi, msg.ts.nb) + 1;
                    Event e = new Event(id, "receive", msg.content, new Horloge(id, Hi));
                    log.add(e);
                    System.out.println(e);
                    in.close();
                    client.close();
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }).start();
    }

    @Override
    public void run() {
        startServer(); // start listening

        try { Thread.sleep(1000); } catch (InterruptedException e) {} // wait for all servers

        Random rand = new Random();
        for (int i = 0; i < 5; i++) {
            try { Thread.sleep(rand.nextInt(500)); } catch (InterruptedException e) {}
            int choice = rand.nextInt(2);
            if (choice == 0) internalEvent();
            else {
                List<Integer> destIds = new ArrayList<>(otherPorts.keySet());
                destIds.remove(Integer.valueOf(id));
                int destId = destIds.get(rand.nextInt(destIds.size()));
                sendMessage(destId, "Hello from P" + id);
            }
        }
    }
}