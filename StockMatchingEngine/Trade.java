package StockMatchingEngine;

public record Trade(int stockId, long sequence, OrderId buy, OrderId sell, long quantity, long price) {}
