package StockMatchingEngine;

import java.util.*;
public record MatchResult(List<Order> orders, List<Trade> trades) { public MatchResult { orders=List.copyOf(orders); trades=List.copyOf(trades); } }
