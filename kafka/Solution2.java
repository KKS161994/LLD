package kafka;



import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Solution2 {
    record Message(int partition, int offset, String key, String value) {}

    static final class Partition {
        private final int id;
        private final List<Message> log = new ArrayList<>();
        Partition(int id) { this.id = id; }
        synchronized Message append(String key, String value) {
            Message m = new Message(id, log.size(), key, value);
            log.add(m);
            return m;
        }
        synchronized Optional<Message> fetch(int offset) {
            if (offset < 0 || offset > log.size())
                throw new IllegalArgumentException("Invalid offset");
            return offset == log.size() ? Optional.empty() : Optional.of(log.get(offset));
        }
    }

    static final class Topic {
        private final List<Partition> partitions;
        private final AtomicInteger roundRobin = new AtomicInteger();
        Topic(int count) {
            if (count <= 0) throw new IllegalArgumentException("Partition count");
            List<Partition> list = new ArrayList<>();
            for (int i = 0; i < count; i++) list.add(new Partition(i));
            partitions = List.copyOf(list);
        }
        Message publish(String key, String value) {
            Objects.requireNonNull(value);
            int p = Math.floorMod(key == null ? roundRobin.getAndIncrement() : key.hashCode(), partitions.size());
            return partitions.get(p).append(key, value);
        }
    }

    static final class ConsumerGroup {
        private final String topic;
        private final Map<Integer, String> owners;
        private final Map<Integer, Integer> committed = new HashMap<>();
        private final Map<String, Consumer> members;
        ConsumerGroup(KafkaBroker broker, String id, String topic, int count, List<String> names) {
            this.topic = topic;
            names = List.copyOf(names);
            if (names.isEmpty() || new HashSet<>(names).size() != names.size())
                throw new IllegalArgumentException("Empty or duplicate members");
            Map<Integer, String> assignment = new HashMap<>();
            Map<String, Map<Integer, Integer>> positions = new HashMap<>();
            for (String name : names) positions.put(name, new HashMap<>());
            for (int p = 0; p < count; p++) {
                String owner = names.get(p % names.size());
                assignment.put(p, owner);
                committed.put(p, 0);
                positions.get(owner).put(p, committed.get(p));
            }
            owners = Map.copyOf(assignment);
            Map<String, Consumer> clients = new HashMap<>();
            for (String name : names)
                clients.put(name, new Consumer(broker, id, name, positions.get(name)));
            members = Map.copyOf(clients);
        }
        void validate(Consumer c, int p) {
            if (members.get(c.id) != c || !c.id.equals(owners.get(p)))
                throw new IllegalArgumentException("Partition not assigned");
        }
        synchronized void commit(Consumer c, int p, int next, int readPosition) {
            validate(c, p);
            if (next < committed.get(p) || next > readPosition)
                throw new IllegalArgumentException("Invalid commit");
            committed.put(p, next);
        }
        synchronized int checkpoint(Consumer c, int p) {
            validate(c, p);
            return committed.get(p);
        }
    }

    static final class KafkaBroker {
        private final Map<String, Topic> topics = new ConcurrentHashMap<>();
        private final Map<String, ConsumerGroup> groups = new ConcurrentHashMap<>();
        void createTopic(String name, int count) {
            if (topics.putIfAbsent(name, new Topic(count)) != null)
                throw new IllegalArgumentException("Topic exists");
        }
        private Topic topic(String name) {
            Topic t = topics.get(name);
            if (t == null) throw new IllegalArgumentException("Unknown topic");
            return t;
        }
        private ConsumerGroup group(String id) {
            ConsumerGroup g = groups.get(id);
            if (g == null) throw new IllegalArgumentException("Unknown group");
            return g;
        }
        Message publish(String topic, String key, String value) {
            return topic(topic).publish(key, value);
        }
        void createGroup(String id, String topic, List<String> members) {
            ConsumerGroup g = new ConsumerGroup(this, id, topic, topic(topic).partitions.size(), members);
            if (groups.putIfAbsent(id, g) != null)
                throw new IllegalArgumentException("Group exists");
        }
        Consumer consumer(String groupId, String memberId) {
            Consumer c = group(groupId).members.get(memberId);
            if (c == null) throw new IllegalArgumentException("Unknown member");
            return c;
        }
        private Optional<Message> fetch(Consumer c, int p, int offset) {
            ConsumerGroup g = group(c.groupId);
            g.validate(c, p);
            return topic(g.topic).partitions.get(p).fetch(offset);
        }
        private void commit(Consumer c, int p, int next, int readPosition) {
            group(c.groupId).commit(c, p, next, readPosition);
        }
    }

    static final class Producer {
        private final KafkaBroker broker;
        Producer(KafkaBroker broker) { this.broker = broker; }
        Message publish(String topic, String key, String value) {
            return broker.publish(topic, key, value);
        }
    }

    static final class Consumer {
        private final KafkaBroker broker;
        private final String groupId, id;
        private final Map<Integer, Integer> positions;
        private Consumer(KafkaBroker broker, String groupId, String id, Map<Integer, Integer> positions) {
            this.broker = broker;
            this.groupId = groupId;
            this.id = id;
            this.positions = new HashMap<>(positions);
        }
        Set<Integer> assignedPartitions() { return Set.copyOf(positions.keySet()); }
        private int position(int p) {
            Integer offset = positions.get(p);
            if (offset == null) throw new IllegalArgumentException("Partition not assigned");
            return offset;
        }
        synchronized Optional<Message> poll(int p) {
            int offset = position(p);
            Optional<Message> message = broker.fetch(this, p, offset);
            if (message.isPresent()) positions.put(p, offset + 1);
            return message;
        }
        synchronized void commit(int p, int nextOffset) {
            broker.commit(this, p, nextOffset, position(p));
        }
        synchronized int readPosition(int p) { return position(p); }
        int committedPosition(int p) { return broker.group(groupId).checkpoint(this, p); }
    }

    // Executable smoke tests (no external dependencies).
    static void check(boolean condition) {
        if (!condition) throw new AssertionError("Check failed");
    }
    static void rejects(Runnable action) {
        try { action.run(); } catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("Expected rejection");
    }
    public static void main(String[] args) throws Exception {
        KafkaBroker b = new KafkaBroker();
        b.createTopic("orders", 2);
        b.createTopic("other", 1);
        rejects(() -> b.createTopic("orders", 2));
        rejects(() -> b.createTopic("bad", 0));
        Producer a = new Producer(b), z = new Producer(b);
        check(a.publish("orders", null, "M0").partition() == 0);
        check(z.publish("orders", null, "M1").partition() == 1);
        check(a.publish("orders", null, "").partition() == 0);
        b.createGroup("G1", "orders", List.of("C1", "C2", "idle"));
        b.createGroup("G2", "orders", List.of("C1"));
        Consumer c = b.consumer("G1", "C1"), d = b.consumer("G2", "C1");
        check(b.consumer("G1", "idle").assignedPartitions().isEmpty());
        check(c.poll(0).orElseThrow().value().equals("M0"));
        check(c.poll(0).orElseThrow().value().isEmpty());
        check(c.poll(0).isEmpty() && c.readPosition(0) == 2);
        check(c.committedPosition(0) == 0);
        c.commit(0, 1);
        rejects(() -> c.commit(0, 0));
        rejects(() -> c.commit(0, 3));
        rejects(() -> c.poll(1));
        rejects(() -> b.fetch(c, 1, 0));
        check(d.poll(0).orElseThrow().value().equals("M0"));
        check(d.committedPosition(0) == 0);
        check(a.publish("orders", "b", "later").partition() == 0);
        check(z.publish("orders", "b", "same key").partition() == 0);
        check(c.poll(0).orElseThrow().value().equals("later"));
        rejects(() -> b.createGroup("G1", "other", List.of("C3")));
        rejects(() -> b.createGroup("bad", "other", List.of("x", "x")));
        b.createGroup("solo", "other", List.of("reader"));
        Consumer reader = b.consumer("solo", "reader");
        try (ExecutorService pool = Executors.newFixedThreadPool(3)) {
            Future<?> f1 = pool.submit(() -> { for (int i = 0; i < 500; i++) a.publish("other", null, "a"); });
            Future<?> f2 = pool.submit(() -> { for (int i = 0; i < 500; i++) z.publish("other", null, "z"); });
            Future<?> f3 = pool.submit(() -> {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                for (int i = 0; i < 1000;) {
                    if (System.nanoTime() > deadline) throw new AssertionError("Timed out");
                    Optional<Message> m = reader.poll(0);
                    if (m.isPresent()) check(m.get().offset() == i++);
                    else Thread.yield();
                }
            });
            f1.get(); f2.get(); f3.get();
        }
        check(reader.poll(0).isEmpty());
        reader.commit(0, 1000);
        check(reader.committedPosition(0) == 1000);
        System.out.println("All MVP smoke tests passed");
    }
}
