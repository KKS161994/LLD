package InMemoryTransactionDb;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

import InMemoryTransactionDb.Solution.KeyedValue;

/***
 * Your design decisions are now sufficient to begin implementation:
 * - Shared database with independent transaction sessions.
 * - Deferred writes and read-your-own-writes.
 * - Optimistic version validation across the entire read/write set.
 * - Sorted lock acquisition during commit.
 * - Validate all keys before applying any writes.
 * - Rollback discards staged changes.
 * - Implicit transactions for standalone operations.
 * Solution
 */

public class Solution {

    public static void main(String[] args) {
        System.out.println("InMemoryTransactionDb is running");
    }

    enum Type {
        GET,
        PUT
    }

    record PutOperation(String key, Object value) {
    }

    static class Transaction {
        private final Database database;
        private Map<String, KeyedValue> readValues;
        private Map<String, Object> pendingWrites;
        private Object lock;

        Transaction(Database database) {
            this.pendingWrites = new ConcurrentHashMap<>();
            this.database = database;
            readValues = new HashMap<>();
            this.lock = new Object();
        }

        Object get(String key) {
            if (pendingWrites.containsKey(key)) {
                return pendingWrites.get(key);
            }

            return readValues.computeIfAbsent(key, database::getValue).value;

        }

        void put(String key, Object value) {
            pendingWrites.put(key, value);
        }

        void commit() {
            List<String> lockSet = Stream.concat(pendingWrites.keySet().stream(), readValues.keySet().stream())
                    .distinct()
                    .sorted()
                    .toList();
            List<ReentrantLock> acquiredLocks = new ArrayList<>();
            try {

                for (String lockString : lockSet) {
                    ReentrantLock lock = database.getLock(lockString);

                    if (!lock.tryLock()) {
                        throw new IllegalStateException("Lock unavailable");
                    }

                    acquiredLocks.add(lock);
                }

                boolean areVersionConsistent = validateForVersion(readValues);
                if (!areVersionConsistent) {

                    throw new IllegalStateException("DB value changed");
                }

                for (Map.Entry<String, Object> entry : pendingWrites.entrySet())
                    database.put(entry.getKey(), entry.getValue());

            } catch (Exception exception) {
                throw exception;
            } finally {
                for (ReentrantLock lock : acquiredLocks) {
                    lock.unlock();
                }
                clearValues();
            }

        }

        private boolean validateForVersion(Map<String, KeyedValue> finalKeyValue) {
            for (Map.Entry<String, KeyedValue> entry : finalKeyValue.entrySet()) {
                String key = entry.getKey();
                int version = entry.getValue().version;
                if (database.getValue(key) != null && database.getValue(key).version != version)
                    return false;
            }
            return true;

        }

        void clearValues() {
            synchronized (lock) {
                readValues.clear();
                pendingWrites.clear();
            }
        }

        void rollback() {
            clearValues();
        }

        void rollback(List<PutOperation> executedOperations) {
            rollback();
        }
    }

    static class TransactionService {
        private final Database database;
        private Transaction currentTransaction;

        TransactionService(Database db) {
            this.database = db;
        }

        void begin() {
            currentTransaction = new Transaction(database);
        }

        Object get(String key) {
            Object result = null;
            if (currentTransaction != null) {

                result = currentTransaction.get(key);
            }
            Transaction tempTransaction = new Transaction(database);
            result = tempTransaction.get(key);
            return result;
        }

        void put(String key, Object value) {
            if (currentTransaction != null) {

                currentTransaction.put(key, value);
            }
            Transaction tempTransaction = new Transaction(database);
            tempTransaction.put(key, value);
            tempTransaction.commit();
        }

        void commit() {
            if (currentTransaction == null) {
                throw new IllegalStateException(
                        "No active transaction");
            }
            try {
                currentTransaction.commit();

            } finally {
                currentTransaction = null;
            }
        }

        void rollback() {
            if (currentTransaction == null)
                return;
            currentTransaction.rollback();
            currentTransaction = null;

        }

    }

    class ObservedValue {
        Object value;
        int version;

        ObservedValue(Object value, int version) {
            this.value = value;
            this.version = version;
        }
    }

    static class KeyedValue {
        Object value;
        int version;

        KeyedValue(Object value, int version) {
            this.value = value;
            this.version = version;
        }

    }

    static class Database {

        Map<String, KeyedValue> sharedMap;
        private final Map<String, ReentrantLock> keyLocks = new ConcurrentHashMap<>();

        Database() {
            this.sharedMap = new ConcurrentHashMap<>();
        }

        void put(String key, Object value) {
            int version = -1;
            ReentrantLock lock = getLock(key);
            if (sharedMap.containsKey(key)) {
                version = sharedMap.get(key).version;
            }
            sharedMap.put(key, new KeyedValue(value, version + 1));
            keyLocks.put(key, lock);
        }

        KeyedValue getValue(String key) {
            ReentrantLock lock = getLock(key);
            lock.lock();
            try {
                KeyedValue current = sharedMap.get(key);

                return current == null ? new KeyedValue(null, -1)
                        : new KeyedValue(
                                current.value,
                                current.version);
            } finally {
                lock.unlock();
            }

        }

        ReentrantLock getLock(String key) {
            return keyLocks.computeIfAbsent(
                    key, k -> new ReentrantLock());
        }

    }

}
