package StockMatchingEngine;

public record PlaceOrderCommand(Order order) implements ExchangeCommand {}
