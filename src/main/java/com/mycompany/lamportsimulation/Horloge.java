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

class Horloge implements Serializable {
    int s;  
    int nb;  

    Horloge(int s, int nb) {
        this.s = s;
        this.nb = nb;
    }

    @Override
    public String toString() {
        return "(" + s + "," + nb + ")";
    }
}

