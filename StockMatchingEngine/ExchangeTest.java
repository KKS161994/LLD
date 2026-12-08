package StockMatchingEngine;

import java.util.*;
import java.util.concurrent.*;
import java.time.Duration;
import static java.util.concurrent.TimeUnit.SECONDS;

public class ExchangeTest {
    static void check(boolean ok, String message) { if (!ok) throw new AssertionError(message); }
    public static void main(String[] args) throws Exception {
        var e = ExchangeApplication.create(List.of(new Stock(1,"A"), new Stock(2,"B")), 10000);
        var s1=e.placeOrder(1,1,Side.SELL,90,2);
        var s2=e.placeOrder(1,2,Side.SELL,105,6);
        var s3=e.placeOrder(1,3,Side.SELL,105,2);
        var b1=e.placeOrder(1,4,Side.BUY,110,5);
        var b2=e.placeOrder(1,5,Side.BUY,100,4);
        var b3=e.placeOrder(1,6,Side.BUY,105,4);
        var bid=e.placeOrder(2,1,Side.BUY,120,1);
        var ask=e.placeOrder(2,2,Side.SELL,100,1);
        e.shutdown(Duration.ofSeconds(5));
        check(e.getOrder(s1).remaining()==0,"full fill");
        check(e.getOrder(b1).remaining()==0,"multi fill");
        check(e.getTrades(b1).get(0).price()==90,"resting ask price");
        check(e.getOrder(s2).remaining()==0 && e.getOrder(s3).remaining()==1,"FIFO and partial");
        check(e.getOrder(b2).remaining()==4,"non crossing");
        check(e.getTrades(b3).get(0).sell().equals(s2),"FIFO priority");
        check(e.getTrades(ask).getFirst().price()==120,"resting bid price");
        try { e.placeOrder(1,1,Side.BUY,1,1); throw new AssertionError("closed"); }
        catch(RejectedExecutionException expected) {}
        var c = ExchangeApplication.create(List.of(new Stock(1,"A")), 10000);
        List<OrderId> ids = Collections.synchronizedList(new ArrayList<>());
        try(var pool=Executors.newVirtualThreadPerTaskExecutor()) {
            for(int i=0;i<1000;i++) { final int j=i; pool.submit(()->ids.add(c.placeOrder(1,j,j%2==0?Side.BUY:Side.SELL,100,1))); }
        }
        c.close();
        check(ids.size()==1000,"all accepted");
        check(new HashSet<>(ids).size()==1000,"unique ids");
        for(var id:ids) { check(c.getOrder(id).remaining()==0,"concurrent fill"); check(c.getTrades(id).size()==1,"one trade"); }
        check(c.metrics(1).trades()==500,"trade count");
        System.out.println("PASS: price-time priority, partial/full fills, resting prices, isolation, shutdown, 1000 concurrent submissions");
    }
}
