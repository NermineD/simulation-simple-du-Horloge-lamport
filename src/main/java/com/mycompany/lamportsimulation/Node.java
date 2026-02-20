/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package com.mycompany.lamportsimulation;
import java.util.Random;

/**
 *
 * @author amel
 */
class Node extends Thread {
    private int id;
    private int clock = 0;
    private Node[] allNodes;
    private Random rand = new Random();

    public Node(int id, Node[] allNodes) {
        this.id = id;
        this.allNodes = allNodes;
    }

    // Local event: just increment clock
    private void localEvent() {
        clock++;
        System.out.println("Node " + id + " LOCAL EVENT → clock = " + clock);
    }

    // Send message to another node
    private void sendMessage(Node target) {
        clock++;
        int ts = clock;
        System.out.println("Node " + id + " SEND to Node " + target.id + " → ts = " + ts);
        target.receiveMessage(ts);
    }

    // Receive message and update clock (Lamport rule)
    public synchronized void receiveMessage(int ts) {
        clock = Math.max(clock, ts) + 1;
        System.out.println("Node " + id + " RECEIVE msg(ts=" + ts + ") → new clock = " + clock);
    }

    @Override
    public void run() {
        try {
            for (int i = 0; i < 5; i++) {   // do 5 events
                Thread.sleep(rand.nextInt(500) + 200);

                int action = rand.nextInt(2); // 0 = local, 1 = send

                if (action == 0) {
                    localEvent();
                } else {
                    // choose random target, not itself
                    Node target;
                    do {
                        target = allNodes[rand.nextInt(allNodes.length)];
                    } while (target == this);

                    sendMessage(target);
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
