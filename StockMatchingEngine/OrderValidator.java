package StockMatchingEngine;

@FunctionalInterface public interface OrderValidator { void validate(long customer, Side side,long price,long qty); }
