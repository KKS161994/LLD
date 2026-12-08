package StockMatchingEngine;

import java.util.*;
import java.util.function.LongSupplier;
public final class PriceTimeMatchingStrategy implements MatchingStrategy {
 private final ExecutionPricePolicy pricing;
 public PriceTimeMatchingStrategy(ExecutionPricePolicy pricing){this.pricing=Objects.requireNonNull(pricing);}
 public MatchResult match(Order accepted, OrderBook book, LongSupplier sequence){
  Order incoming=accepted.open(); var updates=new ArrayList<Order>(); var trades=new ArrayList<Trade>();
  while(incoming.remaining()>0){
   Order resting=book.bestOpposite(incoming.side());
   if(resting==null)break;
   Order buy=incoming.side()==Side.BUY?incoming:resting, sell=incoming.side()==Side.SELL?incoming:resting;
   if(buy.price()<sell.price())break;
   long price=pricing.price(incoming,resting);
   if(price<sell.price() || price>buy.price())throw new IllegalStateException("invalid execution price");
   long qty=Math.min(incoming.remaining(),resting.remaining());
   trades.add(new Trade(incoming.id().stockId(),sequence.getAsLong(),buy.id(),sell.id(),qty,price));
   incoming=incoming.fill(qty); resting=resting.fill(qty); book.updateHead(resting); updates.add(resting);
  }
  if(incoming.remaining()>0)book.rest(incoming);
  updates.add(incoming); return new MatchResult(updates,trades);
 }
}
