package StockMatchingEngine;

import java.util.*;

public final class ExchangeApplication {
    public static ExchangeService create(List<Stock> stocks, int capacity) {
        if (capacity <= 0)
            throw new IllegalArgumentException("capacity");
        return new ExchangeService(
                new PipelineRegistry(stocks, s -> new StockExecutionPipeline(s, capacity,
                        new PriceTimeMatchingStrategy(new RestingPricePolicy()), new InMemoryExecutionRepository())),
                new DefaultOrderValidator());
    }

    public static void main(String[] args) {
        var e = create(List.of(new Stock(1, "AMAZON")), 100);
        var sell = e.placeOrder(1, 1, Side.SELL, 100, 2);
        var buy = e.placeOrder(1, 2, Side.BUY, 110, 3);
        e.close();
        System.out.println(e.getOrder(buy));
        System.out.println(e.getTrades(sell));
    }
}
