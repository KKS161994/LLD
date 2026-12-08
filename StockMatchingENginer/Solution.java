package StockMatchingENginer;

import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.stream.Collectors;


public class Solution {
    static record Stock(int id, String name) {
    };

    static enum Type {
        SELL,
        BUY,
    }

    static enum Status {
        CREATED,
        PARTIAL,
        CLOSED,
        FAILED,
    }

    static record Order(int id, int stockId, int customerId, int qty, int limitPrice, Type type, Status status) {
    }

    static class ConsumerService {
        private final StockService stockService;
        private AtomicInteger orderIdGenerator;

        ConsumerService(StockService stockService) {
            this.stockService = stockService;
            orderIdGenerator = new AtomicInteger();
            orderIdGenerator.set(-1);
        }

        List<Stock> getStocks() {
            return new ArrayList<>();
        }

        int sellStock(int stockid, int customerId, int qty, int limit) {
            return createOrder(stockid, customerId, qty, limit, Type.SELL);
        }

        int buyStock(int stockid, int customerId, int qty, int limit) {
            return createOrder(stockid, customerId, qty, limit, Type.BUY);
        }

        private int createOrder(int stockid, int customerId, int qty, int limit, Type type) {
            return stockService.placeOrder(new Order(orderIdGenerator.incrementAndGet(), stockid, customerId, qty,
                    limit, type, Status.CREATED));
        }

        private String getStatus(int id) {
            return stockService.getStatus(id);
        }
    }

    record StockLocks(ReentrantLock lock, Condition buyCondition, Condition sellCondition) {
    }

    static class StockService {
        private Map<Integer, Queue<Order>> stockInventory;
        private Map<Integer, Queue<Order>> stockRequest;
        private Map<Integer, Stock> stocks;
        private Map<Integer, Order> orders;
        private Map<Integer, StockLocks> stockLocks;
        private ExecutorService executors;
        private Object lock;
        private Thread thread;
        private boolean isRunning = true;
        Comparator<Order> buyComparator = Comparator.comparingInt(Order::limitPrice)
                .reversed()
                .thenComparingInt(Order::id);

        Comparator<Order> sellComparator = Comparator.comparingInt(Order::limitPrice)
                .thenComparingInt(Order::id);

        StockService(List<Stock> stock) {
            this.stockInventory = new HashMap<>();
            this.stockRequest = new HashMap<>();
            this.stocks = stock.stream().collect(Collectors.toMap(
                    Stock::id, Function.identity()));
            this.orders = new HashMap<>();

            this.stockLocks = stock.stream()
                    .collect(Collectors.toMap(Stock::id, s -> {
                        ReentrantLock lock = new ReentrantLock();
                        return new StockLocks(lock, lock.newCondition(), lock.newCondition());
                    }));
            this.executors = Executors.newVirtualThreadPerTaskExecutor();

            thread = Thread.ofPlatform().start(this::match);
            isRunning = true;

        }

        void match() {
            synchronized (lock) {
                while (true) {

                }
            }
        }

        int placeOrder(Order order) {
            if (order.type() == Type.BUY) {
                stockRequest.computeIfAbsent(order.stockId, k -> new PriorityQueue<Order>(buyComparator)).add(order);
                orders.put(order.id(), order);
                return order.id();
            } else {
                stockInventory.computeIfAbsent(order.stockId, k -> new PriorityQueue<Order>(sellComparator)).add(order);
                orders.put(order.id(), order);
                return order.id();
            }
        }

        public List<Stock> getStocks() {
            return stocks.values().stream().toList();
        }

        public String getStatus(int id) {
            return orders.get(id).status.toString();
        }

    }

}
