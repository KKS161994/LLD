package DigitalWallet;



import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Digital Wallet — Java 21
 *
 * Scope:
 * - Single JVM
 * - In-memory
 * - Thread-safe transfers
 * - Per-wallet locking
 * - Deterministic lock ordering
 * - Idempotent requests
 * - Ledger and transaction history
 *
 * All monetary amounts are in paise.
 */
public class Solutionv3 {

    enum Status {
        SUCCESS,
        INSUFFICIENT_FUNDS,
        INVALID_REQUEST
    }

    enum Direction {
        DEBIT,
        CREDIT
    }

    record TransferRequest(
            String key,
            long from,
            long to,
            long amount
    ) {}

    record TransferResult(
            String transactionId,
            Status status,
            String message
    ) {}

    record LedgerEntry(
            String transactionId,
            long walletId,
            long amount,
            Direction direction,
            long timestampMillis
    ) {}

    record TransferRecord(
            TransferRequest request,
            TransferResult result,
            List<LedgerEntry> entries
    ) {
        TransferRecord {
            entries = List.copyOf(entries);
        }
    }

    static final class Wallet {

        final long id;

        final ReentrantLock lock = new ReentrantLock();

        // Access only while holding this wallet's lock.
        long balance;

        Wallet(long id) {
            this.id = id;
            this.balance = 0;
        }
    }

    static final class WalletService {

        private final ConcurrentHashMap<Long, Wallet> wallets =
                new ConcurrentHashMap<>();

        /*
         * One caller owns execution for each idempotency key.
         * Concurrent callers wait for the same result.
         */
        private final ConcurrentHashMap<
                String, CompletableFuture<TransferRecord>
                > requests = new ConcurrentHashMap<>();

        /*
         * Protects publication and reads of committed
         * transaction records.
         */
        private final ReentrantLock journalLock =
                new ReentrantLock();

        private final Map<String, TransferRecord> journal =
                new HashMap<>();

        // ---------------------------
        // Wallet creation
        // ---------------------------

        public void createWallet(long walletId) {

            if (walletId <= 0) {
                throw new IllegalArgumentException(
                        "Invalid wallet ID"
                );
            }

            Wallet wallet = new Wallet(walletId);

            if (wallets.putIfAbsent(walletId, wallet) != null) {
                throw new IllegalArgumentException(
                        "Wallet already exists"
                );
            }
        }

        // ---------------------------
        // Setup-only funding
        // ---------------------------

        public void seedFunds(long walletId, long amount) {

            if (amount <= 0) {
                throw new IllegalArgumentException(
                        "Amount must be positive"
                );
            }

            Wallet wallet = requireWallet(walletId);

            wallet.lock.lock();

            try {
                wallet.balance = Math.addExact(
                        wallet.balance,
                        amount
                );
            } finally {
                wallet.lock.unlock();
            }
        }

        // ---------------------------
        // Balance
        // ---------------------------

        public long getBalance(long walletId) {

            Wallet wallet = requireWallet(walletId);

            wallet.lock.lock();

            try {
                return wallet.balance;
            } finally {
                wallet.lock.unlock();
            }
        }

        // ---------------------------
        // Public transfer API
        // ---------------------------

        public TransferResult transfer(TransferRequest request) {

            if (request == null ||
                    request.key() == null ||
                    request.key().isBlank()) {

                throw new IllegalArgumentException(
                        "Idempotency key required"
                );
            }

            CompletableFuture<TransferRecord> mine =
                    new CompletableFuture<>();

            CompletableFuture<TransferRecord> existing =
                    requests.putIfAbsent(
                            request.key(),
                            mine
                    );

            /*
             * Another thread has already registered
             * this idempotency key.
             */
            if (existing != null) {

                // Never wait while holding wallet locks.
                TransferRecord previous = existing.join();

                if (!previous.request().equals(request)) {
                    throw new IllegalArgumentException(
                            "Idempotency key conflict"
                    );
                }

                return previous.result();
            }

            /*
             * This thread owns execution for this key.
             */
            try {

                TransferRecord record = executeTransfer(request);

                mine.complete(record);

                return record.result();

            } catch (Throwable failure) {

                /*
                 * Unexpected execution failures are not
                 * cached as business outcomes.
                 *
                 * Production recovery would require
                 * persistent transaction state.
                 */
                requests.remove(request.key(), mine);

                mine.completeExceptionally(failure);

                throw failure;
            }
        }

        // ---------------------------
        // Transfer implementation
        // ---------------------------

        private TransferRecord executeTransfer(
                TransferRequest request
        ) {

            if (request.amount() <= 0 ||
                    request.from() == request.to()) {

                return publishFailure(
                        request,
                        Status.INVALID_REQUEST,
                        "Invalid transfer parameters"
                );
            }

            Wallet sender = wallets.get(request.from());
            Wallet receiver = wallets.get(request.to());

            if (sender == null || receiver == null) {

                return publishFailure(
                        request,
                        Status.INVALID_REQUEST,
                        "Wallet not found"
                );
            }

            /*
             * Acquire wallet locks in ascending ID order.
             *
             * A -> B and B -> A therefore acquire
             * locks in the same order.
             */
            Wallet first =
                    sender.id < receiver.id ? sender : receiver;

            Wallet second =
                    sender.id < receiver.id ? receiver : sender;

            first.lock.lock();

            try {
                second.lock.lock();

                try {

                    // Validate under locks.
                    if (sender.balance < request.amount()) {

                        return publishFailure(
                                request,
                                Status.INSUFFICIENT_FUNDS,
                                "Insufficient balance"
                        );
                    }

                    /*
                     * Calculate both balances before
                     * mutating either wallet.
                     */
                    long newSenderBalance = Math.subtractExact(
                            sender.balance,
                            request.amount()
                    );

                    long newReceiverBalance = Math.addExact(
                            receiver.balance,
                            request.amount()
                    );

                    String transactionId =
                            UUID.randomUUID().toString();

                    long timestamp =
                            System.currentTimeMillis();

                    // Prepare immutable ledger entries.
                    LedgerEntry debit = new LedgerEntry(
                            transactionId,
                            sender.id,
                            request.amount(),
                            Direction.DEBIT,
                            timestamp
                    );

                    LedgerEntry credit = new LedgerEntry(
                            transactionId,
                            receiver.id,
                            request.amount(),
                            Direction.CREDIT,
                            timestamp
                    );

                    TransferResult result = new TransferResult(
                            transactionId,
                            Status.SUCCESS,
                            "Transfer completed"
                    );

                    TransferRecord record = new TransferRecord(
                            request,
                            result,
                            List.of(debit, credit)
                    );

                    /*
                     * Commit section.
                     *
                     * Lock order:
                     * wallet locks -> journal lock.
                     *
                     * All potentially allocating record
                     * construction is done beforehand.
                     */
                    journalLock.lock();

                    try {

                        /*
                         * Publish journal record first.
                         * HashMap insertion may allocate,
                         * so it precedes balance mutations.
                         */
                        journal.put(request.key(), record);

                        /*
                         * Primitive long assignments do
                         * not allocate or throw.
                         *
                         * Both wallet locks remain held.
                         */
                        sender.balance = newSenderBalance;
                        receiver.balance = newReceiverBalance;

                    } finally {
                        journalLock.unlock();
                    }

                    return record;

                } finally {
                    second.lock.unlock();
                }

            } finally {
                first.lock.unlock();
            }
        }

        // ---------------------------
        // Failed transaction record
        // ---------------------------

        private TransferRecord publishFailure(
                TransferRequest request,
                Status status,
                String reason
        ) {

            TransferResult result = new TransferResult(
                    UUID.randomUUID().toString(),
                    status,
                    reason
            );

            TransferRecord record = new TransferRecord(
                    request,
                    result,
                    List.of()
            );

            journalLock.lock();

            try {
                journal.put(request.key(), record);
            } finally {
                journalLock.unlock();
            }

            return record;
        }

        // ---------------------------
        // Transaction history
        // ---------------------------

        public List<TransferRecord> getHistory(long walletId) {

            requireWallet(walletId);

            journalLock.lock();

            try {
                return journal.values()
                        .stream()
                        .filter(record ->
                                record.request().from() == walletId ||
                                record.request().to() == walletId
                        )
                        .toList();

            } finally {
                journalLock.unlock();
            }
        }

        // ---------------------------
        // Ledger
        // ---------------------------

        public List<LedgerEntry> getLedger(long walletId) {

            return getHistory(walletId)
                    .stream()
                    .flatMap(record -> record.entries().stream())
                    .filter(entry ->
                            entry.walletId() == walletId
                    )
                    .toList();
        }

        // ---------------------------
        // Internal helper
        // ---------------------------

        private Wallet requireWallet(long walletId) {

            Wallet wallet = wallets.get(walletId);

            if (wallet == null) {
                throw new IllegalArgumentException(
                        "Unknown wallet: " + walletId
                );
            }

            return wallet;
        }
    }

    // ===========================
    // CONCURRENCY TESTS
    // ===========================

    public static void main(String[] args) throws Exception {

        WalletService service = new WalletService();

        service.createWallet(1);
        service.createWallet(2);
        service.createWallet(3);

        // ₹100
        service.seedFunds(1, 10_000);

        ExecutorService executor =
                Executors.newFixedThreadPool(12);

        try {

            /*
             * TEST 1:
             * 100 concurrent transfers of ₹2 each.
             *
             * Only 50 can succeed.
             */
            CountDownLatch start = new CountDownLatch(1);

            List<Future<TransferResult>> futures =
                    new ArrayList<>();

            for (int i = 0; i < 100; i++) {

                final int index = i;

                futures.add(executor.submit(() -> {

                    start.await();

                    long receiver =
                            index % 2 == 0 ? 2 : 3;

                    return service.transfer(
                            new TransferRequest(
                                    "tx-" + index,
                                    1,
                                    receiver,
                                    200
                            )
                    );
                }));
            }

            start.countDown();

            int successCount = 0;

            for (Future<TransferResult> future : futures) {

                TransferResult result = future.get();

                if (result.status() == Status.SUCCESS) {
                    successCount++;
                }
            }

            check(
                    successCount == 50,
                    "Exactly 50 transfers must succeed"
            );

            check(
                    service.getBalance(1) == 0,
                    "Sender balance must be zero"
            );

            long totalBalance =
                    service.getBalance(1) +
                    service.getBalance(2) +
                    service.getBalance(3);

            check(
                    totalBalance == 10_000,
                    "Money conservation violated"
            );

            int creditCount =
                    service.getLedger(2).size() +
                    service.getLedger(3).size();

            check(
                    creditCount == 50,
                    "Incorrect credit ledger count"
            );

            /*
             * TEST 2:
             * 20 concurrent requests with the same key.
             *
             * Transfer must execute exactly once.
             */
            TransferRequest duplicateRequest =
                    new TransferRequest(
                            "duplicate",
                            2,
                            3,
                            100
                    );

            List<Future<TransferResult>> duplicates =
                    new ArrayList<>();

            for (int i = 0; i < 20; i++) {

                duplicates.add(
                        executor.submit(() ->
                                service.transfer(duplicateRequest)
                        )
                );
            }

            TransferResult expected =
                    duplicates.get(0).get();

            for (Future<TransferResult> future : duplicates) {

                check(
                        future.get().equals(expected),
                        "Duplicate request returned different result"
                );
            }

            long matchingTransactions =
                    service.getHistory(2)
                            .stream()
                            .filter(record ->
                                    record.request().key()
                                            .equals("duplicate")
                            )
                            .count();

            check(
                    matchingTransactions == 1,
                    "Duplicate transaction was executed"
            );

            /*
             * TEST 3:
             * Same idempotency key, different request.
             */
            boolean conflictDetected = false;

            try {
                service.transfer(
                        new TransferRequest(
                                "duplicate",
                                2,
                                3,
                                200
                        )
                );

            } catch (IllegalArgumentException ex) {
                conflictDetected = true;
            }

            check(
                    conflictDetected,
                    "Idempotency conflict was not detected"
            );

            System.out.println(
                    "PASS: Concurrent transfers"
            );

            System.out.println(
                    "PASS: No overspending"
            );

            System.out.println(
                    "PASS: Money conservation"
            );

            System.out.println(
                    "PASS: Ledger consistency"
            );

            System.out.println(
                    "PASS: Concurrent idempotency"
            );

            System.out.println(
                    "PASS: Idempotency conflict detection"
            );

            System.out.println(
                    "All tests passed."
            );

        } finally {
            executor.shutdownNow();
        }
    }

    private static void check(
            boolean condition,
            String message
    ) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
