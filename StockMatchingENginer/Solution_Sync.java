package StockMatchingENginer;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class Solution_Sync {

    record Stock(int id, String name) {}

    enum Type {
        BUY, SELL
    }

    enum Status {
        CREATED, OPEN, PARTIAL, CLOSED
    }

    record Order(
            long id,
            int stockId,
            int customerId,
            int originalQty,
            int remainingQty,
            int limitPrice,
            Type type,
            Status status
    ) {}

    record Trade(
            long id,
            int stockId,
            long buyOrderId,
            long sellOrderId,
            int quantity,
            int price
    ) {}

    // ========================================
    // CONSUMER SERVICE
    // ========================================

    static class ConsumerService {

        private final StockService stockService;

        ConsumerService(StockService stockService) {
            this.stockService = stockService;
        }

        List<Stock> getStocks() {
            return stockService.getStocks();
        }

        long buyStock(
                int stockId,
                int customerId,
                int qty,
                int limit
        ) {
            return stockService.placeOrder(
                    stockId, customerId,
                    qty, limit, Type.BUY
            );
        }

        long sellStock(
                int stockId,
                int customerId,
                int qty,
                int limit
        ) {
            return stockService.placeOrder(
                    stockId, customerId,
                    qty, limit, Type.SELL
            );
        }

        Order getOrder(long orderId) {
            return stockService.getOrder(orderId);
        }

        List<Trade> getTrades(long orderId) {
            return stockService.getTrades(orderId);
        }
    }

    // ========================================
    // ORDER BOOK
    // ========================================

    static class OrderBook {

        private final Stock stock;

        private final ReentrantLock lock =
                new ReentrantLock();

        private final Queue<Order> buyQueue =
                new PriorityQueue<>(
                        Comparator
                                .comparingInt(Order::limitPrice)
                                .reversed()
                                .thenComparingLong(Order::id)
                );

        private final Queue<Order> sellQueue =
                new PriorityQueue<>(
                        Comparator
                                .comparingInt(Order::limitPrice)
                                .thenComparingLong(Order::id)
                );

        private final Map<Long, Order> orders =
                new HashMap<>();

        private final Map<Long, List<Trade>> trades =
                new HashMap<>();

        OrderBook(Stock stock) {
            this.stock = stock;
        }

        // Caller must hold the order book lock.
        void addOrder(Order order) {

            orders.put(order.id(), order);

            if (order.type() == Type.BUY) {
                buyQueue.add(order);
            } else {
                sellQueue.add(order);
            }
        }

        // Caller must hold the order book lock.
        void match(AtomicLong tradeIdGenerator) {

            while (!buyQueue.isEmpty()
                    && !sellQueue.isEmpty()) {

                Order buyer = buyQueue.peek();
                Order seller = sellQueue.peek();

                if (buyer.limitPrice()
                        < seller.limitPrice()) {
                    break;
                }

                int quantity = Math.min(
                        buyer.remainingQty(),
                        seller.remainingQty()
                );

                // Older order is the resting order.
                int price = buyer.id() < seller.id()
                        ? buyer.limitPrice()
                        : seller.limitPrice();

                buyQueue.poll();
                sellQueue.poll();

                updateOrder(buyer, quantity, buyQueue);
                updateOrder(seller, quantity, sellQueue);

                Trade trade = new Trade(
                        tradeIdGenerator.incrementAndGet(),
                        stock.id(),
                        buyer.id(),
                        seller.id(),
                        quantity,
                        price
                );

                trades.computeIfAbsent(
                        buyer.id(), k -> new ArrayList<>()
                ).add(trade);

                trades.computeIfAbsent(
                        seller.id(), k -> new ArrayList<>()
                ).add(trade);
            }
        }

        private void updateOrder(
                Order order,
                int executedQty,
                Queue<Order> queue
        ) {

            int remainingQty =
                    order.remainingQty() - executedQty;

            Status status = remainingQty == 0
                    ? Status.CLOSED
                    : Status.PARTIAL;

            Order updated = new Order(
                    order.id(),
                    order.stockId(),
                    order.customerId(),
                    order.originalQty(),
                    remainingQty,
                    order.limitPrice(),
                    order.type(),
                    status
            );

            orders.put(updated.id(), updated);

            if (remainingQty > 0) {
                queue.add(updated);
            }
        }
    }

    // ========================================
    // STOCK SERVICE
    // ========================================

    static class StockService {

        private final Map<Integer, OrderBook> orderBooks;

        private final Map<Long, Integer> orderToStock =
                new ConcurrentHashMap<>();

        private final AtomicLong orderIdGenerator =
                new AtomicLong();

        private final AtomicLong tradeIdGenerator =
                new AtomicLong();

        StockService(List<Stock> stocks) {

            Map<Integer, OrderBook> books = new HashMap<>();

            for (Stock stock : stocks) {

                if (books.putIfAbsent(
                        stock.id(),
                        new OrderBook(stock)
                ) != null) {
                    throw new IllegalArgumentException(
                            "Duplicate stock"
                    );
                }
            }

            orderBooks = Map.copyOf(books);
        }

        long placeOrder(
                int stockId,
                int customerId,
                int qty,
                int limit,
                Type type
        ) {

            OrderBook book = getBook(stockId);

            if (qty <= 0 || limit <= 0) {
                throw new IllegalArgumentException(
                        "Invalid quantity or price"
                );
            }

            Objects.requireNonNull(type);

            book.lock.lock();

            try {

                // Generate ID inside the lock to
                // preserve per-stock acceptance order.
                long orderId =
                        orderIdGenerator.incrementAndGet();

                Order order = new Order(
                        orderId,
                        stockId,
                        customerId,
                        qty,
                        qty,
                        limit,
                        type,
                        Status.OPEN
                );

                book.addOrder(order);

                orderToStock.put(orderId, stockId);

                // Synchronous execution
                book.match(tradeIdGenerator);

                return orderId;

            } finally {
                book.lock.unlock();
            }
        }

        Order getOrder(long orderId) {

            OrderBook book = getBookForOrder(orderId);

            book.lock.lock();

            try {
                return book.orders.get(orderId);
            } finally {
                book.lock.unlock();
            }
        }

        List<Trade> getTrades(long orderId) {

            OrderBook book = getBookForOrder(orderId);

            book.lock.lock();

            try {
                return List.copyOf(
                        book.trades.getOrDefault(
                                orderId, List.of()
                        )
                );
            } finally {
                book.lock.unlock();
            }
        }

        List<Stock> getStocks() {

            return orderBooks.values()
                    .stream()
                    .map(book -> book.stock)
                    .toList();
        }

        private OrderBook getBook(int stockId) {

            OrderBook book = orderBooks.get(stockId);

            if (book == null) {
                throw new NoSuchElementException(
                        "Unknown stock: " + stockId
                );
            }

            return book;
        }

        private OrderBook getBookForOrder(long orderId) {

            Integer stockId = orderToStock.get(orderId);

            if (stockId == null) {
                throw new NoSuchElementException(
                        "Unknown order: " + orderId
                );
            }

            return getBook(stockId);
        }
    }

    // ========================================
    // TEST
    // ========================================

    public static void main(String[] args) {

        StockService stockService = new StockService(
                List.of(
                        new Stock(1, "AMAZON"),
                        new Stock(2, "GOOGLE")
                )
        );

        ConsumerService consumer =
                new ConsumerService(stockService);

        long sell1 = consumer.sellStock(1, 101, 2, 90);
        long sell2 = consumer.sellStock(1, 102, 6, 105);

        long buy1 = consumer.buyStock(1, 201, 5, 110);
        long buy2 = consumer.buyStock(1, 202, 4, 100);

        System.out.println(consumer.getOrder(sell1));
        System.out.println(consumer.getOrder(sell2));
        System.out.println(consumer.getOrder(buy1));
        System.out.println(consumer.getOrder(buy2));

        System.out.println(consumer.getTrades(buy1));
    }
}