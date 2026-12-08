package StockMatchingEngine;

import java.util.*;
public final class InMemoryExecutionRepository implements ExecutionRepository {
 private final Map<OrderId,Order> orders=new HashMap<>();
 private final Map<OrderId,List<Trade>> trades=new HashMap<>();
 public synchronized void accept(Order o){orders.put(o.id(),o);}
 public synchronized void commit(MatchResult result){
  for(Order o:result.orders())orders.put(o.id(),o);
  for(Trade t:result.trades()){trades.computeIfAbsent(t.buy(),k->new ArrayList<>()).add(t);trades.computeIfAbsent(t.sell(),k->new ArrayList<>()).add(t);}
 }
 public synchronized Order get(OrderId id){Order o=orders.get(id);if(o==null)throw new NoSuchElementException("order "+id);return o;}
 public synchronized List<Trade> trades(OrderId id){get(id);return List.copyOf(trades.getOrDefault(id,List.of()));}
}
