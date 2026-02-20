/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package com.mycompany.lamportsimulation;

/**
 *
 * @author amel
 */
import java.util.*;

public class LamportUtils {

    
    public static List<Event> globalOrder(List<Processus> processes) {
        
        List<Event> allEvents = new ArrayList<>();
        for (Processus p : processes) {
            allEvents.addAll(p.log);
        }

        
        allEvents.sort((e1, e2) -> {
            if (e1.timestamp.nb != e2.timestamp.nb)
                return Integer.compare(e1.timestamp.nb, e2.timestamp.nb);
            else
                return Integer.compare(e1.timestamp.s, e2.timestamp.s);
        });

        return allEvents;
    }

    
    public static void printGlobalOrder(List<Event> events) {
        System.out.println("\n=== Global Total Order of Events ===");
        for (Event e : events) {
            System.out.println(e);
        }
    }
}

