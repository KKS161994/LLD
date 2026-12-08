package StockMatchingENginer;




import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;

public class Solution_Async_V2 {

    enum Side {
        BUY, SELL
    }

    enum Status {
        ACCEPTED, OPEN, PARTIAL, FILLED
    }

    enum PipelineStatus {
        RUNNING, DRAINING, STOPPED, FAILED
    }

    record Stock(int id, String name) {}

    record OrderId(int stockId, long sequence) {}

    record Trade(
            long id,
            int stockId,
            OrderId buyOrderId,
            OrderId sellOrderId,
            long quantity,
            long price
    ) {}

    // ==========================================
    // DOMAIN: ORDER STATE AND TRANSITIONS
    // ==========================================

    record Order(
            OrderId id,
            int customerId,
            Side side,
            long price,
            long originalQty,
            long remainingQty,
            Status status
    ) {

        Order open() {
            return new Order(
                    id, customerId, side, price,
                    originalQty, remainingQty, Status.OPEN
            );
        }

        Order fill(long quantity) {

            if (quantity <= 0 || quantity > remainingQty)
                throw new IllegalArgumentException(
                        "Invalid execution quantity");

            long remaining = remainingQty - quantity;

            return new Order(
                    id, customerId, side, price,
                    originalQty, remaining,
                    remaining == 0
                            ? Status.FILLED
                            : Status.PARTIAL
            );
        }
    }

    record MatchResult(
            List<Order> updatedOrders,
            List<Trade> trades
    ) {}

    // ==========================================
    // ORDER BOOK: OUTSTANDING ORDER STATE
    // ==========================================

    static class OrderBook {

        private final NavigableMap<Long, Deque<Order>> buys =
                new TreeMap<>(Comparator.reverseOrder());

        private final NavigableMap<Long, Deque<Order>> sells =
                new TreeMap<>();

        private NavigableMap<Long, Deque<Order>> side(
                Side side
        ) {
            return side == Side.BUY ? buys : sells;
        }

        Order bestOpposite(Side incomingSide) {

            var opposite = side(
                    incomingSide == Side.BUY
                            ? Side.SELL : Side.BUY
            );

            return opposite.isEmpty()
                    ? null
                    : opposite.firstEntry()
                              .getValue()
                              .peekFirst();
        }

        void add(Order order) {

            side(order.side())
                    .computeIfAbsent(
                            order.price(),
                            k -> new ArrayDeque<>()
                    )
                    .addLast(order);
        }

        void updateHead(Order updated) {

            var levels = side(updated.side());
            var queue = levels.get(updated.price());

            if (queue == null || queue.isEmpty()
                    || !queue.peekFirst().id().equals(updated.id()))
                throw new IllegalStateException(
                        "Invalid order book update");

            queue.removeFirst();

            if (updated.remainingQty() > 0)
                queue.addFirst(updated);

            if (queue.isEmpty())
                levels.remove(updated.price());
        }
    }

    // ==========================================
    // STRATEGY: CORE BUSINESS FUNCTIONALITY
    // ==========================================

    interface MatchingStrategy {

        MatchResult match(
                Order incoming,
                OrderBook book,
                java.util.function.LongSupplier tradeId
        );
    }

    static class PriceTimeMatchingStrategy
            implements MatchingStrategy {

        @Override
        public MatchResult match(
                Order accepted,
                OrderBook book,
                java.util.function.LongSupplier tradeId
        ) {

            Order incoming = accepted.open();

            List<Order> updates = new ArrayList<>();
            List<Trade> trades = new ArrayList<>();

            while (incoming.remainingQty() > 0) {

                Order resting =
                        book.bestOpposite(incoming.side());

                if (resting == null)
                    break;

                Order buy = incoming.side() == Side.BUY
                        ? incoming : resting;

                Order sell = incoming.side() == Side.SELL
                        ? incoming : resting;

                // Check price compatibility
                if (buy.price() < sell.price())
                    break;

                // Calculate execution
                long quantity = Math.min(
                        incoming.remainingQty(),
                        resting.remainingQty()
                );

                // Resting order determines execution price
                long price = resting.price();

                Trade trade = new Trade(
                        tradeId.getAsLong(),
                        incoming.id().stockId(),
                        buy.id(),
                        sell.id(),
                        quantity,
                        price
                );

                // Apply state transitions
                incoming = incoming.fill(quantity);
                resting = resting.fill(quantity);

                book.updateHead(resting);

                updates.add(resting);
                trades.add(trade);
            }

            // Unexecuted quantity becomes a resting order
            if (incoming.remainingQty() > 0)
                book.add(incoming);

            updates.add(incoming);

            return new MatchResult(updates, trades);
        }
    }

    // ==========================================
    // STOCK PIPELINE: ASYNC EXECUTION
    // ==========================================

    static class StockPipeline {

        private final Stock stock;
        private final OrderBook book = new OrderBook();

        private final MatchingStrategy strategy;

        private final BlockingQueue<Order> incoming;

        private final Map<OrderId, Order> orders =
                new ConcurrentHashMap<>();

        private final Map<OrderId, List<Trade>> trades =
                new HashMap<>();

        private final ReentrantLock admissionLock =
                new ReentrantLock();

        private final ReadWriteLock stateLock =
                new ReentrantReadWriteLock();

        private final CountDownLatch terminated =
                new CountDownLatch(1);

        private volatile PipelineStatus status =
                PipelineStatus.RUNNING;

        private volatile Throwable failure;

        private long orderSequence;
        private long tradeSequence;

        StockPipeline(
                Stock stock,
                MatchingStrategy strategy,
                int queueCapacity
        ) {
            this.stock = stock;
            this.strategy = strategy;

            this.incoming =
                    new ArrayBlockingQueue<>(queueCapacity);
        }

        // Producer: accept and enqueue an order
        OrderId submit(
                int customerId,
                Side side,
                long quantity,
                long price
        ) {

            admissionLock.lock();

            try {
                if (status != PipelineStatus.RUNNING
                        || failure != null)
                    throw new RejectedExecutionException(
                            "Stock pipeline unavailable");

                if (incoming.remainingCapacity() == 0)
                    throw new RejectedExecutionException(
                            "Stock pipeline overloaded");

                OrderId id = new OrderId(
                        stock.id(),
                        orderSequence =
                                Math.incrementExact(orderSequence)
                );

                Order order = new Order(
                        id,
                        customerId,
                        side,
                        price,
                        quantity,
                        quantity,
                        Status.ACCEPTED
                );

                orders.put(id, order);

                if (!incoming.offer(order)) {
                    orders.remove(id);

                    throw new RejectedExecutionException(
                            "Stock pipeline overloaded");
                }

                return id;

            } finally {
                admissionLock.unlock();
            }
        }

        // Consumer: one logical worker per stock
        void run() {

            try {
                while (true) {

                    Order order = incoming.poll(
                            100, TimeUnit.MILLISECONDS
                    );

                    if (order != null) {
                        process(order);

                    } else if (
                            status == PipelineStatus.DRAINING
                                    && incoming.isEmpty()
                    ) {
                        status = PipelineStatus.STOPPED;
                        return;
                    }
                }

            } catch (Throwable exception) {

                admissionLock.lock();

                try {
                    failure = exception;
                    status = PipelineStatus.FAILED;
                } finally {
                    admissionLock.unlock();
                }

                if (exception instanceof InterruptedException)
                    Thread.currentThread().interrupt();

                if (exception instanceof Error error)
                    throw error;

            } finally {
                terminated.countDown();
            }
        }

        // Atomic matching and state publication
        private void process(Order order) {

            stateLock.writeLock().lock();

            try {
                MatchResult result = strategy.match(
                        order,
                        book,
                        () -> tradeSequence =
                                Math.incrementExact(tradeSequence)
                );

                for (Order updated : result.updatedOrders())
                    orders.put(updated.id(), updated);

                for (Trade trade : result.trades()) {

                    trades.computeIfAbsent(
                            trade.buyOrderId(),
                            k -> new ArrayList<>()
                    ).add(trade);

                    trades.computeIfAbsent(
                            trade.sellOrderId(),
                            k -> new ArrayList<>()
                    ).add(trade);
                }

            } catch (Throwable exception) {
                failure = exception;
                throw exception;

            } finally {
                stateLock.writeLock().unlock();
            }
        }

        Order getOrder(OrderId id) {

            stateLock.readLock().lock();

            try {
                ensureReadable();

                Order order = orders.get(id);

                if (order == null)
                    throw new NoSuchElementException(
                            "Unknown order");

                return order;

            } finally {
                stateLock.readLock().unlock();
            }
        }

        List<Trade> getTrades(OrderId id) {

            stateLock.readLock().lock();

            try {
                ensureReadable();

                if (!orders.containsKey(id))
                    throw new NoSuchElementException(
                            "Unknown order");

                return List.copyOf(
                        trades.getOrDefault(id, List.of())
                );

            } finally {
                stateLock.readLock().unlock();
            }
        }

        private void ensureReadable() {
            if (failure != null)
                throw new IllegalStateException(
                        "Stock pipeline failed", failure);
        }

        void stopAccepting() {

            admissionLock.lock();

            try {
                if (status == PipelineStatus.RUNNING)
                    status = PipelineStatus.DRAINING;

            } finally {
                admissionLock.unlock();
            }
        }

        boolean awaitTermination(long nanos)
                throws InterruptedException {

            return terminated.await(
                    Math.max(0, nanos),
                    TimeUnit.NANOSECONDS
            );
        }

        PipelineStatus getStatus() {
            return status;
        }
    }

    // ==========================================
    // MATCHING ENGINE: FACADE AND ROUTING
    // ==========================================

    static class MatchingEngine implements AutoCloseable {

        private final Map<Integer, StockPipeline> pipelines;

        private final ExecutorService executor;

        private final ReadWriteLock lifecycleLock =
                new ReentrantReadWriteLock(true);

        private boolean closed;

        MatchingEngine(
                List<Stock> stocks,
                MatchingStrategy strategy,
                int queueCapacity
        ) {

            Objects.requireNonNull(strategy);

            if (queueCapacity <= 0)
                throw new IllegalArgumentException(
                        "Invalid queue capacity");

            Map<Integer, StockPipeline> registry =
                    new HashMap<>();

            for (Stock stock : stocks) {

                StockPipeline pipeline = new StockPipeline(
                        stock, strategy, queueCapacity
                );

                if (registry.putIfAbsent(
                        stock.id(), pipeline) != null)
                    throw new IllegalArgumentException(
                            "Duplicate stock");
            }

            pipelines = Map.copyOf(registry);

            executor =
                    Executors.newVirtualThreadPerTaskExecutor();

            pipelines.values().forEach(
                    pipeline -> executor.submit(pipeline::run)
            );
        }

        long validatePositive(long value) {

            if (value <= 0)
                throw new IllegalArgumentException(
                        "Value must be positive");

            return value;
        }

        OrderId buy(
                int stockId,
                int customerId,
                long quantity,
                long price
        ) {
            return placeOrder(
                    stockId, customerId,
                    Side.BUY, quantity, price
            );
        }

        OrderId sell(
                int stockId,
                int customerId,
                long quantity,
                long price
        ) {
            return placeOrder(
                    stockId, customerId,
                    Side.SELL, quantity, price
            );
        }

        OrderId placeOrder(
                int stockId,
                int customerId,
                Side side,
                long quantity,
                long price
        ) {

            validatePositive(quantity);
            validatePositive(price);
            Objects.requireNonNull(side);

            lifecycleLock.readLock().lock();

            try {
                if (closed)
                    throw new IllegalStateException(
                            "Matching engine closed");

                return getPipeline(stockId).submit(
                        customerId, side, quantity, price
                );

            } finally {
                lifecycleLock.readLock().unlock();
            }
        }

        private StockPipeline getPipeline(int stockId) {

            StockPipeline pipeline = pipelines.get(stockId);

            if (pipeline == null)
                throw new IllegalArgumentException(
                        "Unknown stock: " + stockId);

            return pipeline;
        }

        Order getOrder(OrderId id) {
            return getPipeline(id.stockId()).getOrder(id);
        }

        List<Trade> getTrades(OrderId id) {
            return getPipeline(id.stockId()).getTrades(id);
        }

        PipelineStatus getPipelineStatus(int stockId) {
            return getPipeline(stockId).getStatus();
        }

        List<Stock> getStocks() {
            return pipelines.values()
                    .stream()
                    .map(pipeline -> pipeline.stock)
                    .toList();
        }

        @Override
        public synchronized void close() {

            lifecycleLock.writeLock().lock();

            try {
                if (closed)
                    return;

                closed = true;

                pipelines.values().forEach(
                        StockPipeline::stopAccepting
                );

                executor.shutdown();

            } finally {
                lifecycleLock.writeLock().unlock();
            }

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(10);

            try {
                for (StockPipeline pipeline : pipelines.values()) {

                    if (!pipeline.awaitTermination(
                            deadline - System.nanoTime())) {

                        executor.shutdownNow();

                        throw new IllegalStateException(
                                "Pipeline shutdown timed out");
                    }
                }

                for (StockPipeline pipeline : pipelines.values()) {
                    if (pipeline.getStatus()
                            == PipelineStatus.FAILED)
                        throw new IllegalStateException(
                                "Stock pipeline failed",
                                pipeline.failure);
                }

            } catch (InterruptedException exception) {

                executor.shutdownNow();
                Thread.currentThread().interrupt();

                throw new IllegalStateException(
                        "Shutdown interrupted", exception);
            }
        }
    }

    // ==========================================
    // DEMONSTRATION AND BASIC TESTS
    // ==========================================

    private static void check(
            boolean condition,
            String message
    ) {
        if (!condition)
            throw new AssertionError(message);
    }

    public static void main(String[] args) {

        MatchingEngine engine = new MatchingEngine(
                List.of(
                        new Stock(1, "AMAZON"),
                        new Stock(2, "GOOGLE")
                ),
                new PriceTimeMatchingStrategy(),
                10_000
        );

        OrderId sell1, sell2, buy1, buy2;

        try (engine) {

            sell1 = engine.sell(1, 101, 2, 90);
            sell2 = engine.sell(1, 102, 6, 105);

            buy1 = engine.buy(1, 201, 5, 110);
            buy2 = engine.buy(1, 202, 4, 100);

            // Independent stock pipeline
            engine.sell(2, 301, 10, 200);
            engine.buy(2, 401, 10, 210);
        }

        // Shutdown drains accepted orders before returning.

        check(engine.getOrder(sell1).status()
                == Status.FILLED, "Sell1 should be filled");

        check(engine.getOrder(sell2).remainingQty()
                == 3, "Sell2 should have 3 shares remaining");

        check(engine.getOrder(buy1).status()
                == Status.FILLED, "Buy1 should be filled");

        check(engine.getOrder(buy2).status()
                == Status.OPEN, "Buy2 should remain open");

        List<Trade> executions = engine.getTrades(buy1);

        check(executions.size() == 2,
                "Expected two trades");

        check(executions.get(0).quantity() == 2
                        && executions.get(0).price() == 90,
                "Incorrect first execution");

        check(executions.get(1).quantity() == 3
                        && executions.get(1).price() == 105,
                "Incorrect second execution");

        for (OrderId id : List.of(sell1, sell2, buy1, buy2))
            System.out.println(engine.getOrder(id));

        executions.forEach(System.out::println);

        System.out.println("All basic tests passed");
    }
}