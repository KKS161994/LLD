package StockMatchingEngine;

public sealed interface ExchangeCommand permits PlaceOrderCommand { Order order(); }
