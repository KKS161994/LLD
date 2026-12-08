package StockMatchingEngine;

import java.util.*;
/** Thread confined: only its pipeline worker may access it. */
public final class OrderBook {
 private final NavigableMap<Long,PriceLevel> bids=new TreeMap<>(Comparator.reverseOrder());
 private final NavigableMap<Long,PriceLevel> asks=new TreeMap<>();
 private NavigableMap<Long,PriceLevel> side(Side s){return s==Side.BUY?bids:asks;}
 public Order bestOpposite(Side incoming){var m=side(incoming==Side.BUY?Side.SELL:Side.BUY); return m.isEmpty()?null:m.firstEntry().getValue().head();}
 public void rest(Order o){side(o.side()).computeIfAbsent(o.price(),k->new PriceLevel()).add(o);}
 public void updateHead(Order o){var m=side(o.side()); var l=m.get(o.price()); l.replaceHead(o); if(l.empty())m.remove(o.price());}
}
