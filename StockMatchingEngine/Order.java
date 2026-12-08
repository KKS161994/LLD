package StockMatchingEngine;

public record Order(OrderId id, long customerId, Side side, long price, long quantity, long remaining, Status status) {
 public Order fill(long qty) {
  if(qty <= 0 || qty > remaining) throw new IllegalArgumentException("fill");
  long r=remaining-qty; return new Order(id,customerId,side,price,quantity,r,r==0?Status.FILLED:Status.PARTIAL);
 }
 public Order open() { return new Order(id,customerId,side,price,quantity,remaining,Status.OPEN); }
}
