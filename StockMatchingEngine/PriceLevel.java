package StockMatchingEngine;

import java.util.ArrayDeque;
final class PriceLevel {
 private final ArrayDeque<Order> fifo=new ArrayDeque<>();
 void add(Order o){fifo.addLast(o);}
 Order head(){return fifo.getFirst();}
 void replaceHead(Order o){fifo.removeFirst(); if(o.remaining()>0) fifo.addFirst(o);}
 boolean empty(){return fifo.isEmpty();}
}
