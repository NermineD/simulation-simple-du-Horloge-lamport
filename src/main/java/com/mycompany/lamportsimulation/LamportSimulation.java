/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 */

package com.mycompany.lamportsimulation;

import java.util.*;
/**
 *
 * @author amel
 */

public class LamportSimulation {
    public static void main(String[] args) throws InterruptedException {
        Map<Integer, Integer> ports = new HashMap<>();
        ports.put(1, 5001);
        ports.put(2, 5002);
        ports.put(3, 5003);

        Processus[] processes = new Processus[3];
        for (int i = 0; i < 3; i++) {
            processes[i] = new Processus(i + 1, ports.get(i + 1), ports);
        }

        for (Processus p : processes) p.start();
        for (Processus p : processes) p.join();

        // Print logs per process
        for (Processus p : processes) {
            System.out.println("\n--- Log of Process P" + p.id + " ---");
            for (Event e : p.log) System.out.println(e);
        }
        List<Event> orderedEvents = LamportUtils.globalOrder(Arrays.asList(processes));
        LamportUtils.printGlobalOrder(orderedEvents);
    }
}

