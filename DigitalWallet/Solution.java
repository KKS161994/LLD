package DigitalWallet;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

public class Solution {

    record Wallet(Double balance) {
    }

    record User(long id, String name, String email) {
    }

    static class UserService {
        private ConcurrentHashMap<Long, User> userMap = new ConcurrentHashMap<>();

        private static UserService userService;

        private UserService() {

        }

        public static UserService getInstance() {
            if (userService == null) {
                userService = new UserService();
            }
            return userService;
        }

        User getUser(long userId) {
            return userMap.get(userId);
        }

        boolean addUser(long id, String name, String email) {
            return userMap.putIfAbsent(id, new User(id, name, email)) == null;
        }
    }

    public static class WalletState {
        private ConcurrentHashMap<Long, Wallet> userToWalletMap = new ConcurrentHashMap<>();

        static WalletState empty() {
            return new WalletState();
        }

        public ConcurrentHashMap<Long, Wallet> getUserToWalletMap() {
            return userToWalletMap;
        }

    }

    /**
     * InnerSolution
     */
    public static class WallerService {
        private static final WallerService INSTANCE = new WallerService();
        private WalletState state = WalletState.empty();

        public static WallerService getInstance() {
            return INSTANCE;
        }

        WalletState getWalletState() {
            return state;
        }

        void updateState(WalletState state) {
            this.state = state;
        }
    }

    enum Type {
        CREDIT,
        DEBIT,
    }

    record Transaction(double money, Type type, long timestamp) {
    }

    static class LedgerService {
        private Map<Long, Set<Transaction>> userTransactionMap = new ConcurrentHashMap<>();

        public Map<Long, Set<Transaction>> getUserTransactionMap() {
            return userTransactionMap;
        }

    }

    static class TransferService {
        public static final TransferService INSTANCE = new TransferService();
        public static final LedgerService LEDGER = new LedgerService();

        boolean transfer(User userA, User userB, Double balance) {
            LEDGER.getUserTransactionMap().putIfAbsent(userA.id, new HashSet<>());
            LEDGER.getUserTransactionMap().putIfAbsent(userB.id, new HashSet<>());
            LEDGER.getUserTransactionMap().get(userA.id)
                    .add(new Transaction(balance, Type.DEBIT, Instant.now().toEpochMilli()));
            LEDGER.getUserTransactionMap().get(userB.id)
                    .add(new Transaction(balance, Type.CREDIT, Instant.now().toEpochMilli()));
            return false;
        }
    }

    static class WalletService {
        UserService userService = UserService.getInstance();
        AtomicInteger idIncrementor = new AtomicInteger();
        static WallerService wallerService = WallerService.getInstance();
        Object lock = new Object();
        TransferService transferService;
        private WalletState walletState;

        public void WallerService(int capacity) {
            transferService = TransferService.INSTANCE;
        }

        long createUser(long id, String name, String email) {
            synchronized (lock) {

                userService.addUser(idIncrementor.incrementAndGet(), name, email);
                
                return idIncrementor.get();
            }
        }

        boolean transferMoney(long userAId, long userBId, double money) {
            synchronized (lock) {

                Wallet walletA = walletState.getUserToWalletMap().get(userAId);
                Wallet walletB = walletState.getUserToWalletMap().get(userBId);
                walletState = wallerService.getWalletState();
                if (walletState.getUserToWalletMap().get(userAId).balance < money)
                    return false;
                User userA = userService.getUser(userAId);
                User userB = userService.getUser(userBId);
                transferService.transfer(userA, userB, money);
                

                Wallet userAwallet = new Wallet(walletA.balance - money);
                Wallet userBwallet = new Wallet(walletB.balance + money);
                walletState.getUserToWalletMap().put(userAId, userAwallet);
                walletState.getUserToWalletMap().put(userAId, userBwallet);
                wallerService.updateState(walletState);
            }

            return true;
        }

        Double getUserBalance(long userId) {
            synchronized (lock) {
                walletState = wallerService.getWalletState();
                if (!walletState.getUserToWalletMap().containsKey(userId))
                    return 0.0;
                return walletState.getUserToWalletMap().get(userId).balance();
            }
        }

    }

}
