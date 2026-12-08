package StockMatchingEngine;

public final class RestingPricePolicy implements ExecutionPricePolicy { public long price(Order incoming, Order resting){return resting.price();} }
