/*
 * Click nbfs://nbhost/SystemFileSystem/Templates/Licenses/license-default.txt to change this license
 * Click nbfs://nbhost/SystemFileSystem/Templates/Classes/Class.java to edit this template
 */
package com.mycompany.lamportsimulation;

import java.io.Serializable;

/**
 *
 * @author amel
 */
class Message implements Serializable {
    String content;
    Horloge ts;
    int senderId;

    Message(String content, Horloge ts, int senderId) {
        this.content = content;
        this.ts = ts;
        this.senderId = senderId;
    }

    @Override
    public String toString() {
        return "From P" + senderId + " [" + ts + "]: " + content;
    }
}

