package DigitalWallet;


import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

public class Solutionv4 {

    // ==================== DOMAIN ====================

    enum Status {
        SUCCESS,
        FAILED
    }

    enum EntryType {
        DEBIT,
        CREDIT
    }

    record Wallet(
            long id,
            long ownerId,
            long balancePaise
    ) {}

    record TransferRequest(
            String idempotencyKey,
            long fromWalletId,
            long toWalletId,
            long amountPaise
    ) {}

    record TransferResult(
            String transactionId,
            Status status,
            String message
    ) {}

    record LedgerEntry(
            String transactionId,
            long walletId,
            EntryType type,
            long amountPaise,
            long timestamp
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

    // ==================== WALLET STORE ====================

    static final class WalletStore {

        private final ConcurrentHashMap<Long, ReentrantLock> locks =
                new ConcurrentHashMap<>();

        ReentrantLock lockFor(long walletId) {
            return locks.computeIfAbsent(
                    walletId,
                    ignored -> new ReentrantLock()
            );
        }
    }

    // ==================== IMMUTABLE STATE ====================

    record FinancialState(
            Map<Long, Wallet> wallets,
            Map<String, TransferRecord> transfers
    ) {
        FinancialState {
            wallets = Map.copyOf(wallets);
            transfers = Map.copyOf(transfers);
        }

        static FinancialState empty() {
            return new FinancialState(Map.of(), Map.of());
        }
    }

    // ==================== COMMITTER ====================

    static final class TransferCommitter {

        private final ReentrantLock commitLock =
                new ReentrantLock();

        private volatile FinancialState state =
                FinancialState.empty();

        FinancialState snapshot() {
            return state;
        }

        Wallet getWallet(long walletId) {
            Wallet wallet = state.wallets().get(walletId);

            if (wallet == null) {
                throw new IllegalArgumentException(
                        "Wallet not found: " + walletId
                );
            }

            return wallet;
        }

        void createWallet(long walletId, long ownerId) {
            commitLock.lock();

            try {
                FinancialState current = state;

                if (current.wallets().containsKey(walletId)) {
                    throw new IllegalArgumentException(
                            "Wallet already exists"
                    );
                }

                Map<Long, Wallet> wallets =
                        new HashMap<>(current.wallets());

                wallets.put(
                        walletId,
                        new Wallet(walletId, ownerId, 0)
                );

                state = new FinancialState(
                        wallets,
                        current.transfers()
                );

            } finally {
                commitLock.unlock();
            }
        }

        void deposit(long walletId, long amount) {
            if (amount <= 0) {
                throw new IllegalArgumentException(
                        "Invalid amount"
                );
            }

            commitLock.lock();

            try {
                FinancialState current = state;
                Wallet wallet = requireWallet(
                        current, walletId
                );

                long newBalance = Math.addExact(
                        wallet.balancePaise(),
                        amount
                );

                Map<Long, Wallet> wallets =
                        new HashMap<>(current.wallets());

                wallets.put(
                        walletId,
                        new Wallet(
                                wallet.id(),
                                wallet.ownerId(),
                                newBalance
                        )
                );

                state = new FinancialState(
                        wallets,
                        current.transfers()
                );

            } finally {
                commitLock.unlock();
            }
        }

        TransferRecord commitTransfer(
                TransferRequest request
        ) {
            commitLock.lock();

            try {
                FinancialState current = state;

                Wallet sender = requireWallet(
                        current, request.fromWalletId()
                );

                Wallet receiver = requireWallet(
                        current, request.toWalletId()
                );

                String transactionId =
                        UUID.randomUUID().toString();

                if (sender.balancePaise()
                        < request.amountPaise()) {

                    TransferRecord failed =
                            new TransferRecord(
                                    request,
                                    new TransferResult(
                                            transactionId,
                                            Status.FAILED,
                                            "Insufficient funds"
                                    ),
                                    List.of()
                            );

                    publishRecord(current, failed);
                    return failed;
                }

                long senderBalance = Math.subtractExact(
                        sender.balancePaise(),
                        request.amountPaise()
                );

                long receiverBalance = Math.addExact(
                        receiver.balancePaise(),
                        request.amountPaise()
                );

                long timestamp =
                        System.currentTimeMillis();

                LedgerEntry debit = new LedgerEntry(
                        transactionId,
                        sender.id(),
                        EntryType.DEBIT,
                        request.amountPaise(),
                        timestamp
                );

                LedgerEntry credit = new LedgerEntry(
                        transactionId,
                        receiver.id(),
                        EntryType.CREDIT,
                        request.amountPaise(),
                        timestamp
                );

                TransferRecord record =
                        new TransferRecord(
                                request,
                                new TransferResult(
                                        transactionId,
                                        Status.SUCCESS,
                                        "Transfer completed"
                                ),
                                List.of(debit, credit)
                        );

                Map<Long, Wallet> wallets =
                        new HashMap<>(current.wallets());

                wallets.put(
                        sender.id(),
                        new Wallet(
                                sender.id(),
                                sender.ownerId(),
                                senderBalance
                        )
                );

                wallets.put(
                        receiver.id(),
                        new Wallet(
                                receiver.id(),
                                receiver.ownerId(),
                                receiverBalance
                        )
                );

                Map<String, TransferRecord> transfers =
                        new HashMap<>(current.transfers());

                transfers.put(
                        request.idempotencyKey(),
                        record
                );

                // Single atomic publication point.
                state = new FinancialState(
                        wallets,
                        transfers
                );

                return record;

            } finally {
                commitLock.unlock();
            }
        }

        private void publishRecord(
                FinancialState current,
                TransferRecord record
        ) {
            Map<String, TransferRecord> transfers =
                    new HashMap<>(current.transfers());

            transfers.put(
                    record.request().idempotencyKey(),
                    record
            );

            state = new FinancialState(
                    current.wallets(),
                    transfers
            );
        }

        private Wallet requireWallet(
                FinancialState state,
                long walletId
        ) {
            Wallet wallet = state.wallets().get(walletId);

            if (wallet == null) {
                throw new IllegalArgumentException(
                        "Wallet not found: " + walletId
                );
            }

            return wallet;
        }

        List<TransferRecord> history(long walletId) {
            FinancialState snapshot = state;

            return snapshot.transfers()
                    .values()
                    .stream()
                    .filter(record ->
                            record.request().fromWalletId()
                                    == walletId
                            ||
                            record.request().toWalletId()
                                    == walletId
                    )
                    .toList();
        }

        List<LedgerEntry> ledger(long walletId) {
            return history(walletId)
                    .stream()
                    .flatMap(record ->
                            record.entries().stream()
                    )
                    .filter(entry ->
                            entry.walletId() == walletId
                    )
                    .toList();
        }
    }

    // ==================== IDEMPOTENCY ====================

    static final class IdempotencyCoordinator {

        record Pending(
                TransferRequest request,
                CompletableFuture<TransferRecord> future
        ) {}

        private final ConcurrentHashMap<String, Pending> pending =
                new ConcurrentHashMap<>();

        TransferRecord executeOnce(
                TransferRequest request,
                Supplier<TransferRecord> operation
        ) {
            Pending mine = new Pending(
                    request,
                    new CompletableFuture<>()
            );

            Pending existing = pending.putIfAbsent(
                    request.idempotencyKey(),
                    mine
            );

            if (existing != null) {

                if (!existing.request().equals(request)) {
                    throw new IllegalArgumentException(
                            "Idempotency key conflict"
                    );
                }

                return existing.future().join();
            }

            try {
                TransferRecord result = operation.get();

                mine.future().complete(result);

                return result;

            } catch (Throwable failure) {

                mine.future().completeExceptionally(
                        failure
                );

                pending.remove(
                        request.idempotencyKey(),
                        mine
                );

                throw failure;
            }
        }
    }

    // ==================== WALLET SERVICE ====================

    static final class WalletService {

        private final TransferCommitter committer;
        private final AtomicLong nextWalletId =
                new AtomicLong(1);

        WalletService(TransferCommitter committer) {
            this.committer = committer;
        }

        long createWallet(long ownerId) {
            if (ownerId <= 0) {
                throw new IllegalArgumentException(
                        "Invalid owner"
                );
            }

            long walletId =
                    nextWalletId.getAndIncrement();

            committer.createWallet(walletId, ownerId);

            return walletId;
        }

        long getBalance(long walletId) {
            return committer
                    .getWallet(walletId)
                    .balancePaise();
        }

        /*
         * Test funding helper.
         * Real funding requires authorization and
         * an auditable deposit transaction.
         */
        void deposit(long walletId, long amountPaise) {
            committer.deposit(walletId, amountPaise);
        }
    }

    // ==================== TRANSFER SERVICE ====================

    static final class TransferService {

        private final WalletStore walletStore;
        private final TransferCommitter committer;
        private final IdempotencyCoordinator idempotency;

        TransferService(
                WalletStore walletStore,
                TransferCommitter committer,
                IdempotencyCoordinator idempotency
        ) {
            this.walletStore = walletStore;
            this.committer = committer;
            this.idempotency = idempotency;
        }

        TransferResult transfer(TransferRequest request) {

            validate(request);

            TransferRecord record =
                    idempotency.executeOnce(
                            request,
                            () -> executeTransfer(request)
                    );

            return record.result();
        }

        private TransferRecord executeTransfer(
                TransferRequest request
        ) {
            long firstId = Math.min(
                    request.fromWalletId(),
                    request.toWalletId()
            );

            long secondId = Math.max(
                    request.fromWalletId(),
                    request.toWalletId()
            );

            ReentrantLock first =
                    walletStore.lockFor(firstId);

            ReentrantLock second =
                    walletStore.lockFor(secondId);

            first.lock();

            try {
                second.lock();

                try {
                    return committer.commitTransfer(
                            request
                    );

                } finally {
                    second.unlock();
                }

            } finally {
                first.unlock();
            }
        }

        private void validate(TransferRequest request) {

            if (request == null ||
                    request.idempotencyKey() == null ||
                    request.idempotencyKey().isBlank() ||
                    request.fromWalletId()
                            == request.toWalletId() ||
                    request.amountPaise() <= 0) {

                throw new IllegalArgumentException(
                        "Invalid transfer request"
                );
            }
        }
    }

    // ==================== TEST HARNESS ====================

    public static void main(String[] args)
            throws Exception {

        TransferCommitter committer =
                new TransferCommitter();

        WalletStore walletStore =
                new WalletStore();

        IdempotencyCoordinator idempotency =
                new IdempotencyCoordinator();

        WalletService walletService =
                new WalletService(committer);

        TransferService transferService =
                new TransferService(
                        walletStore,
                        committer,
                        idempotency
                );

        long alice = walletService.createWallet(101);
        long bob = walletService.createWallet(102);
        long charlie = walletService.createWallet(103);

        walletService.deposit(alice, 10_000);

        ExecutorService executor =
                Executors.newFixedThreadPool(12);

        try {
            CountDownLatch start =
                    new CountDownLatch(1);

            List<Future<TransferResult>> futures =
                    new ArrayList<>();

            // 100 concurrent requests of ₹2 each.
            for (int i = 0; i < 100; i++) {
                final int index = i;

                futures.add(executor.submit(() -> {
                    start.await();

                    return transferService.transfer(
                            new TransferRequest(
                                    "tx-" + index,
                                    alice,
                                    index % 2 == 0
                                            ? bob : charlie,
                                    200
                            )
                    );
                }));
            }

            start.countDown();

            int successful = 0;

            for (Future<TransferResult> future : futures) {
                if (future.get().status()
                        == Status.SUCCESS) {
                    successful++;
                }
            }

            assertCondition(
                    successful == 50,
                    "Expected exactly 50 successes"
            );

            long total =
                    walletService.getBalance(alice)
                    + walletService.getBalance(bob)
                    + walletService.getBalance(charlie);

            assertCondition(
                    total == 10_000,
                    "Money conservation violated"
            );

            // Concurrent duplicate requests.
            TransferRequest duplicate =
                    new TransferRequest(
                            "duplicate-key",
                            bob,
                            charlie,
                            100
                    );

            List<Future<TransferResult>> duplicates =
                    new ArrayList<>();

            for (int i = 0; i < 20; i++) {
                duplicates.add(
                        executor.submit(() ->
                                transferService.transfer(
                                        duplicate
                                )
                        )
                );
            }

            TransferResult expected =
                    duplicates.get(0).get();

            for (Future<TransferResult> future : duplicates) {
                assertCondition(
                        future.get().equals(expected),
                        "Idempotency violation"
                );
            }

            long duplicateCount =
                    committer.history(bob)
                            .stream()
                            .filter(record ->
                                    record.request()
                                            .idempotencyKey()
                                            .equals("duplicate-key")
                            )
                            .count();

            assertCondition(
                    duplicateCount == 1,
                    "Duplicate transfer executed"
            );

            System.out.println(
                    "Successful transfers: " + successful
            );

            System.out.println(
                    "Alice balance: "
                            + walletService.getBalance(alice)
            );

            System.out.println(
                    "Bob balance: "
                            + walletService.getBalance(bob)
            );

            System.out.println(
                    "Charlie balance: "
                            + walletService.getBalance(charlie)
            );

            System.out.println(
                    "All concurrency tests passed."
            );

        } finally {
            executor.shutdownNow();
        }
    }

    private static void assertCondition(
            boolean condition,
            String message
    ) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
