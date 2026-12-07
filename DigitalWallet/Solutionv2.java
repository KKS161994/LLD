package DigitalWallet;



import java.util.*;

public class Solutionv2 {

    record User(long id, String name, String email) {}

    static final class Wallet {
        final long userId;
        long balance;

        Wallet(long userId, long initialBalance) {
            this.userId = userId;
            this.balance = initialBalance;
        }
    }

    enum TransactionType {
        CREDIT, DEBIT
    }

    record LedgerEntry(
            String transactionId,
            long userId,
            long amount,
            TransactionType type,
            long timestamp
    ) {}

    enum TransferStatus {
        SUCCESS,
        INSUFFICIENT_FUNDS,
        INVALID_REQUEST
    }

    record TransferResult(
            String transactionId,
            TransferStatus status,
            String message
    ) {}

    record TransferRequest(
            String transactionId,
            long senderId,
            long receiverId,
            long amount
    ) {}

    static class WalletService {

        private final Object lock = new Object();

        private final Map<Long, User> users = new HashMap<>();
        private final Map<Long, Wallet> wallets = new HashMap<>();

        private final List<LedgerEntry> ledger = new ArrayList<>();

        // Stores completed successful transfers.
        private final Map<String, TransferRequest> processedRequests =
                new HashMap<>();

        private final Map<String, TransferResult> results =
                new HashMap<>();

        private long nextUserId = 1;

        public long createUser(String name, String email) {
            synchronized (lock) {
                long userId = nextUserId++;

                users.put(userId, new User(userId, name, email));
                wallets.put(userId, new Wallet(userId, 0));

                return userId;
            }
        }

        public long getBalance(long userId) {
            synchronized (lock) {
                Wallet wallet = wallets.get(userId);

                if (wallet == null) {
                    throw new IllegalArgumentException(
                            "Wallet not found: " + userId
                    );
                }

                return wallet.balance;
            }
        }

        // Test/setup helper. In a real system, funds would enter
        // through a separately authorized and audited deposit flow.
        public void deposit(long userId, long amount) {
            synchronized (lock) {
                if (amount <= 0) {
                    throw new IllegalArgumentException(
                            "Amount must be positive"
                    );
                }

                Wallet wallet = requireWallet(userId);

                wallet.balance = Math.addExact(
                        wallet.balance, amount
                );

                ledger.add(new LedgerEntry(
                        UUID.randomUUID().toString(),
                        userId,
                        amount,
                        TransactionType.CREDIT,
                        System.currentTimeMillis()
                ));
            }
        }

        public TransferResult transfer(TransferRequest request) {
            synchronized (lock) {

                if (request == null ||
                        request.transactionId() == null ||
                        request.transactionId().isBlank()) {
                    return new TransferResult(
                            null,
                            TransferStatus.INVALID_REQUEST,
                            "Transaction ID is required"
                    );
                }

                String transactionId = request.transactionId();

                // Idempotency must be checked before executing.
                if (results.containsKey(transactionId)) {

                    TransferRequest original =
                            processedRequests.get(transactionId);

                    if (!original.equals(request)) {
                        return new TransferResult(
                                transactionId,
                                TransferStatus.INVALID_REQUEST,
                                "Transaction ID reused with different parameters"
                        );
                    }

                    return results.get(transactionId);
                }

                if (request.amount() <= 0 ||
                        request.senderId() == request.receiverId()) {
                    return new TransferResult(
                            transactionId,
                            TransferStatus.INVALID_REQUEST,
                            "Invalid transfer parameters"
                    );
                }

                Wallet sender = wallets.get(request.senderId());
                Wallet receiver = wallets.get(request.receiverId());

                if (sender == null || receiver == null) {
                    return new TransferResult(
                            transactionId,
                            TransferStatus.INVALID_REQUEST,
                            "Sender or receiver does not exist"
                    );
                }

                if (sender.balance < request.amount()) {
                    return new TransferResult(
                            transactionId,
                            TransferStatus.INSUFFICIENT_FUNDS,
                            "Insufficient balance"
                    );
                }

                // Validate arithmetic before modifying anything.
                long newSenderBalance =
                        Math.subtractExact(sender.balance, request.amount());

                long newReceiverBalance =
                        Math.addExact(receiver.balance, request.amount());

                long timestamp = System.currentTimeMillis();

                LedgerEntry debit = new LedgerEntry(
                        transactionId,
                        request.senderId(),
                        request.amount(),
                        TransactionType.DEBIT,
                        timestamp
                );

                LedgerEntry credit = new LedgerEntry(
                        transactionId,
                        request.receiverId(),
                        request.amount(),
                        TransactionType.CREDIT,
                        timestamp
                );

                TransferResult result = new TransferResult(
                        transactionId,
                        TransferStatus.SUCCESS,
                        "Transfer completed"
                );

                // Prepare allocations before changing balances.
                // This reduces failure opportunities, but is not
                // equivalent to durable transaction atomicity.
                List<LedgerEntry> newLedger = new ArrayList<>(ledger);
                newLedger.add(debit);
                newLedger.add(credit);

                Map<String, TransferRequest> newRequests =
                        new HashMap<>(processedRequests);
                newRequests.put(transactionId, request);

                Map<String, TransferResult> newResults =
                        new HashMap<>(results);
                newResults.put(transactionId, result);

                // Commit while holding the shared lock.
                sender.balance = newSenderBalance;
                receiver.balance = newReceiverBalance;

                ledger.clear();
                ledger.addAll(newLedger);

                processedRequests.clear();
                processedRequests.putAll(newRequests);

                results.clear();
                results.putAll(newResults);

                return result;
            }
        }

        public List<LedgerEntry> getLedger() {
            synchronized (lock) {
                return List.copyOf(ledger);
            }
        }

        private Wallet requireWallet(long userId) {
            Wallet wallet = wallets.get(userId);

            if (wallet == null) {
                throw new IllegalArgumentException(
                        "Wallet not found: " + userId
                );
            }

            return wallet;
        }
    }

    public static void main(String[] args) throws Exception {

        WalletService service = new WalletService();

        long alice = service.createUser("Alice", "alice@test.com");
        long bob = service.createUser("Bob", "bob@test.com");
        long charlie = service.createUser("Charlie", "charlie@test.com");

        service.deposit(alice, 100_000); // Rs 1000

        TransferRequest first = new TransferRequest(
                "tx-001", alice, bob, 30_000
        );

        System.out.println(service.transfer(first));
        System.out.println(service.transfer(first)); // Retry

        System.out.println("Alice: " + service.getBalance(alice));
        System.out.println("Bob: " + service.getBalance(bob));

        // Same transaction ID, different parameters: reject.
        System.out.println(service.transfer(
                new TransferRequest("tx-001", alice, charlie, 30_000)
        ));

        // Concurrent transfers: only one can succeed.
        TransferRequest second = new TransferRequest(
                "tx-002", alice, bob, 50_000
        );

        TransferRequest third = new TransferRequest(
                "tx-003", alice, charlie, 50_000
        );

        Thread t1 = new Thread(() ->
                System.out.println(service.transfer(second))
        );

        Thread t2 = new Thread(() ->
                System.out.println(service.transfer(third))
        );

        t1.start();
        t2.start();

        t1.join();
        t2.join();

        System.out.println("Final Alice: " + service.getBalance(alice));
        System.out.println("Final Bob: " + service.getBalance(bob));
        System.out.println("Final Charlie: " + service.getBalance(charlie));

        System.out.println("Ledger:");
        service.getLedger().forEach(System.out::println);
    }
}
