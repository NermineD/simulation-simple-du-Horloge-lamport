/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package com.mycompany.lamportsimulation;


/**
 *
 * @author amel
 */

class Event {
    int processId;
    String type;    
    String content; 
    Horloge timestamp;

    Event(int processId, String type, String content, Horloge timestamp) {
        this.processId = processId;
        this.type = type;
        this.content = content;
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "P" + processId + " " + type + " -> " + timestamp + " | " + content;
    }
}


