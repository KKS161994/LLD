package StockMatchingEngine;

@FunctionalInterface public interface ExecutionPricePolicy { long price(Order incoming, Order resting); }
