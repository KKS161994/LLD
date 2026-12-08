package StockMatchingEngine;

import java.util.function.LongSupplier;

public interface MatchingStrategy {
    MatchResult match(Order incoming, OrderBook book, LongSupplier tradeSequence);
}
