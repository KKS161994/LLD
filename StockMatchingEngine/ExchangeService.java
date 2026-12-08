package StockMatchingEngine;

import java.util.*;
import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public final class ExchangeService implements AutoCloseable {
    private final PipelineRegistry registry;
    private final OrderValidator validator;
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);
    private boolean closed;

    public ExchangeService(PipelineRegistry registry, OrderValidator validator) {
        this.registry = registry;
        this.validator = validator;
    }

    public OrderId placeOrder(int stock, long customer, Side side, long price, long qty) {
        validator.validate(customer, side, price, qty);
        lifecycle.readLock().lock();
        try {
            if (closed)
                throw new RejectedExecutionException("closed");
            return registry.get(stock).accept(customer, side, price, qty);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    public Order getOrder(OrderId id) {
        return registry.get(id.stockId()).get(id);
    }

    public List<Trade> getTrades(OrderId id) {
        return registry.get(id.stockId()).trades(id);
    }

    public PipelineMetrics metrics(int stock) {
        return registry.get(stock).metrics();
    }

    public void shutdown(Duration timeout) throws InterruptedException, TimeoutException {
        long budget = timeout.toNanos();
        if (budget < 0)
            throw new IllegalArgumentException("timeout");
        long start = System.nanoTime();
        if (!lifecycle.writeLock().tryLock(budget, TimeUnit.NANOSECONDS))
            throw new TimeoutException("admission busy");
        try {
            closed = true;
            registry.all().forEach(StockExecutionPipeline::drain);
        } finally {
            lifecycle.writeLock().unlock();
        }
        for (var p : registry.all())
            if (!p.await(budget - (System.nanoTime() - start)))
                throw new TimeoutException("draining");
        registry.all().forEach(StockExecutionPipeline::checkHealthy);
    }

    public void close() {
        try {
            shutdown(Duration.ofSeconds(30));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }
}
