package StockMatchingENginer;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class Solution_Async {

    enum Type { BUY, SELL }

    enum Status { CREATED, OPEN, PARTIAL, CLOSED }

    record Stock(int id, String name) {}

    record Order(long id, int stockId, int customerId,
                 int originalQty, int remainingQty,
                 int price, Type type, Status status) {

        Order withRemaining(int remaining) {
            Status next = remaining == 0 ? Status.CLOSED
                    : remaining == originalQty ? Status.OPEN
                    : Status.PARTIAL;

            return new Order(id, stockId, customerId,
                    originalQty, remaining, price, type, next);
        }
    }

    record Trade(int stockId, long buyId, long sellId,
                 int quantity, int price) {}

    // ==========================================
    // ORDER BOOK — STATE AND CORE BUSINESS LOGIC
    // ==========================================

    static class OrderBook {

        final Stock stock;

        final BlockingQueue<Order> incoming =
                new LinkedBlockingQueue<>();

        final Queue<Order> buys = new PriorityQueue<>(
                Comparator.comparingInt(Order::price)
                        .reversed()
                        .thenComparingLong(Order::id));

        final Queue<Order> sells = new PriorityQueue<>(
                Comparator.comparingInt(Order::price)
                        .thenComparingLong(Order::id));

        final Map<Long, Order> orders =
                new ConcurrentHashMap<>();

        final Map<Long, List<Trade>> trades = new HashMap<>();

        final ReentrantLock acceptanceLock = new ReentrantLock();
        final ReentrantLock stateLock = new ReentrantLock();

        OrderBook(Stock stock) {
            this.stock = stock;
        }

        // Core business operation
        private void match() {

            while (!buys.isEmpty() && !sells.isEmpty()) {

                Order buy = buys.peek();
                Order sell = sells.peek();

                if (buy.price() < sell.price()) break;

                int qty = Math.min(
                        buy.remainingQty(), sell.remainingQty());

                int price = buy.id() < sell.id()
                        ? buy.price() : sell.price();

                buys.poll();
                sells.poll();

                update(buy, qty, buys);
                update(sell, qty, sells);

                Trade trade = new Trade(stock.id(),
                        buy.id(), sell.id(), qty, price);

                trades.computeIfAbsent(buy.id(),
                        k -> new ArrayList<>()).add(trade);

                trades.computeIfAbsent(sell.id(),
                        k -> new ArrayList<>()).add(trade);
            }
        }

        private void update(Order order, int executed,
                            Queue<Order> queue) {

            Order updated = order.withRemaining(
                    order.remainingQty() - executed);

            orders.put(updated.id(), updated);

            if (updated.remainingQty() > 0)
                queue.add(updated);
        }

        private void process(Order incomingOrder) {

            stateLock.lock();

            try {
                Order order = incomingOrder.withRemaining(
                        incomingOrder.remainingQty());

                orders.put(order.id(), order);

                if (order.type() == Type.BUY)
                    buys.add(order);
                else
                    sells.add(order);

                match();

            } finally {
                stateLock.unlock();
            }
        }

        // Asynchronous execution
        void run() {
            try {
                while (true) {
                    Order order = incoming.take();

                    if (order == STOP) return;

                    process(order);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        Order getOrder(long id) {
            stateLock.lock();
            try {
                return orders.get(id);
            } finally {
                stateLock.unlock();
            }
        }

        List<Trade> getTrades(long id) {
            stateLock.lock();
            try {
                return List.copyOf(
                        trades.getOrDefault(id, List.of()));
            } finally {
                stateLock.unlock();
            }
        }
    }

    // Sentinel for graceful worker shutdown
    private static final Order STOP = new Order(
            -1, -1, -1, 0, 0, 0, Type.BUY, Status.CLOSED);

    // ==========================================
    // MATCHING ENGINE — ROUTING AND ACCEPTANCE
    // ==========================================

    static class MatchingEngine implements AutoCloseable {

        private final Map<Integer, OrderBook> books =
                new HashMap<>();

        private final Map<Long, OrderBook> orderIndex =
                new ConcurrentHashMap<>();

        private final AtomicLong ids = new AtomicLong();

        private final ExecutorService executor =
                Executors.newVirtualThreadPerTaskExecutor();

        private boolean closed;

        MatchingEngine(List<Stock> stocks) {

            for (Stock stock : stocks) {
                if (books.putIfAbsent(stock.id(),
                        new OrderBook(stock)) != null)
                    throw new IllegalArgumentException(
                            "Duplicate stock");
            }

            books.values().forEach(
                    book -> executor.submit(book::run));
        }

        synchronized long placeOrder(int stockId, int customerId,
                        int qty, int price, Type type) {

            if (closed)
                throw new IllegalStateException("Engine closed");

            OrderBook book = books.get(stockId);

            if (book == null || qty <= 0 || price <= 0 || type == null)
                throw new IllegalArgumentException("Invalid order");

            book.acceptanceLock.lock();

            try {
                long id = ids.incrementAndGet();

                Order order = new Order(id, stockId, customerId,
                        qty, qty, price, type, Status.CREATED);

                book.orders.put(id, order);
                orderIndex.put(id, book);

                book.incoming.add(order);

                return id;

            } finally {
                book.acceptanceLock.unlock();
            }
        }

        private OrderBook findBook(long id) {
            OrderBook book = orderIndex.get(id);

            if (book == null)
                throw new NoSuchElementException("Unknown order");

            return book;
        }

        Order getOrder(long id) {
            return findBook(id).getOrder(id);
        }

        List<Trade> getTrades(long id) {
            return findBook(id).getTrades(id);
        }

        List<Stock> getStocks() {
            return books.values().stream()
                    .map(book -> book.stock).toList();
        }

        @Override
        public void close() {
            synchronized (this) {
                if (!closed) {
                    closed = true;
                    books.values().forEach(
                            book -> book.incoming.add(STOP));
                }
            }

            executor.close();
        }
    }

    // ==========================================
    // TEST
    // ==========================================

    public static void main(String[] args) {

        MatchingEngine engine = new MatchingEngine(
                List.of(new Stock(1, "AMAZON"),
                        new Stock(2, "GOOGLE")));

        long sell1, sell2, buy1, buy2;

        try (engine) {
            sell1 = engine.placeOrder(1, 101, 2, 90, Type.SELL);
            sell2 = engine.placeOrder(1, 102, 6, 105, Type.SELL);

            buy1 = engine.placeOrder(1, 201, 5, 110, Type.BUY);
            buy2 = engine.placeOrder(1, 202, 4, 100, Type.BUY);

            System.out.println(engine.getOrder(buy1));
        }

        // close() waits for workers to drain accepted orders.
        for (long id : List.of(sell1, sell2, buy1, buy2))
            System.out.println(engine.getOrder(id));

        System.out.println(engine.getTrades(buy1));
    }
}