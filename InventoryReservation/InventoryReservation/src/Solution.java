import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class Solution {

    static class Item {
        long id;
        int availableCount = 0;
        int reservedCount = 0;
        int soldItems = 0;

        void addItems(int qty) {
            this.availableCount += qty;
        }

        boolean claim(int qty) {
            if (availableCount < qty)
                return false;
            availableCount -= qty;
            reservedCount += qty;
            return true;
        }

        void release(int qty) {
            if (reservedCount < qty)
                return;
            availableCount += qty;
            reservedCount -= qty;
        }

    }

    static class ItemStore {
        private Map<Long, ReentrantLock> itemLock = new ConcurrentHashMap<>();

        public ReentrantLock getItemLock(long id) {
            itemLock.putIfAbsent(id, new ReentrantLock());
            return itemLock.get(id);
        }

    }

    /**
     * StockUpdlong id, int qtyate
     */
    public record Stock(long id, int qty) {
    }

    static class InventoryService {
        Map<Long, Item> itemsInventory = new ConcurrentHashMap<>();

        ItemStore itemStore;

        InventoryService(ItemStore itemStore) {
            this.itemStore = itemStore;
        }

        boolean addStock(List<Stock> stocks) {
            for (Stock stock : stocks) {
                long itemId = stock.id();
                ReentrantLock lock = itemStore.getItemLock(itemId);
                lock.lock();
                itemsInventory.putIfAbsent(itemId, new Item());
                itemsInventory.get(itemId).addItems(stock.qty());
                lock.unlock();
            }
            return true;
        }

        Map<Long, Item> getStock() {
            return itemsInventory;
        }

        Item getItem(long itemId) {
            return itemsInventory.get(itemId);
        }

        public ReentrantLock getItemLock(long id) {
            return itemStore.getItemLock(id);
        }

        boolean reservItem(long id, int qty) {
            return itemsInventory.get(id).claim(qty);
        }

        void releaseItem(long id, int qty) {
            itemsInventory.get(id).release(qty);
        }
    }

    // Reservation

    // id
    // requiredItems
    // List<items>
    // total_price
    // status

    static enum Status {
        CREATED,
        PENDING,
        CONFIRMED,
        CANCELLED,
        EXPIRED,
    }

    static class Reservation {
        private String idempotencyKey;
        private List<Stock> reqItems;
        private long expiry;
        private double price;
        private Status status = Status.CREATED;

        Reservation() {
            this.reqItems = new ArrayList<>();
        }

        void addItem(Stock item) {
            reqItems.add(item);

        }

        boolean isExpired() {
            return System.currentTimeMillis() >= expiry;
        }

        void rollBack() {

        }

        public List<Stock> getReqItems() {
            return reqItems;
        }
    }

    static class ReservationStore {
        Map<String, ReentrantLock> reservationLocks = new ConcurrentHashMap<>();

        void addReservation(Reservation reservation) {
            reservationLocks.putIfAbsent(reservation.idempotencyKey, new ReentrantLock());

        }
    }

    static record Request(
            String idempotencyKey,
            List<Stock> stocks) {
    }

    static record RequestProcess(
            Request request,
            CompletableFuture<Void> response) {
    }

    static class ReservationService {
        private AtomicLong reservationId = new AtomicLong();
        private ItemStore itemStore;
        private InventoryService inventoryService;
        // Map<String, >

        private Map<String, RequestProcess> pendingRequests = new ConcurrentHashMap<>();
        private ReservationStore reservationStore;

        ReservationService(ItemStore itemStore, InventoryService inventoryService, ReservationStore reservationStore) {
            this.itemStore = itemStore;
            this.inventoryService = inventoryService;
            this.reservationStore = reservationStore;
        }

        boolean reserveItems(Request request) {
            RequestProcess mine = new RequestProcess(request, new CompletableFuture<>());
            RequestProcess existing = pendingRequests.putIfAbsent(request.idempotencyKey(), mine);
            if (existing != null) {
                existing.response.join();
                if (!existing.request.equals(request)) {
                    throw new IllegalArgumentException("Idepmotency key conflict");
                }
            }
            Reservation reservation = new Reservation();
            for (Stock stock : request.stocks()) {
                ReentrantLock lock = inventoryService.getItemLock(stock.id());
                lock.lock();
                if (inventoryService.reservItem(stock.id(), stock.qty())) {
                    reservation.addItem(stock);
                    lock.unlock();
                    continue;
                }
                lock.unlock();
                rollback(reservation);

                return false;
            }

            reservationStore.addReservation(reservation);
            return true;
        }

        void rollback(Reservation reservation) {
            for (Stock stock : reservation.getReqItems()) {
                ReentrantLock lock = inventoryService.getItemLock(stock.id());
                lock.lock();
                inventoryService.releaseItem(stock.id(), stock.qty());
                lock.unlock();
            }
        }
    }

}
