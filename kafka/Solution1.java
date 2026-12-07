package kafka;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Solution1 {
    record Event(long id, String message) {
    }

    record TopicPartition(String topicName, int partitionId) {
    }

    enum OwnerType {
        CONSUMER_GROUP, INDEPENDENT_CONSUMER
    }

    record OffsetKey(OwnerType ownerType, String ownerId, TopicPartition partition) {
    }

    record OffsetRead(TopicPartition partition, int offset) {
    }

    record TopicAssignment(Topic topic, Map<Consumer, Set<Partition>> consumerMap) {
    }

    static class Partition {
        private final TopicPartition identity;
        private final Map<Integer, Event> events = new HashMap<>();
        private int nextOffset;

        Partition(String topic, int id) {
            identity = new TopicPartition(topic, id);
        }

        synchronized void add(Event event) {
            events.put(nextOffset++, event);
        }

        synchronized Optional<Event> poll(int offset) {
            if (offset < 0 || offset > nextOffset)
                throw new IllegalArgumentException("Invalid offset");
            return Optional.ofNullable(events.get(offset));
        }
    }

    static class Topic {
        private final String name;
        private final Map<Integer, Partition> partitions;
        private final AtomicInteger roundRobin = new AtomicInteger();

        Topic(String name, int count) {
            if (count <= 0)
                throw new IllegalArgumentException("Positive partition count required");
            this.name = name;
            Map<Integer, Partition> map = new LinkedHashMap<>();
            for (int i = 0; i < count; i++)
                map.put(i, new Partition(name, i));
            partitions = Collections.unmodifiableMap(map);
        }

        Partition getPartition(int id) {
            Partition p = partitions.get(id);
            if (p == null)
                throw new IllegalArgumentException("Invalid partition");
            return p;
        }

        List<Partition> getPartitions() {
            return List.copyOf(partitions.values());
        }

        int route(String key) {
            return Math.floorMod(key == null ? roundRobin.getAndIncrement() : key.hashCode(), partitions.size());
        }

        void addItemToTopicAtPartition(int id, Event event) {
            getPartition(id).add(event);
        }
    }

    static class KafkaService {
        private final Map<String, Topic> topics = new ConcurrentHashMap<>();
        private final AtomicLong idGenerator = new AtomicLong();
        // All assignment and checkpoint state is guarded by this service's monitor.
        private final Map<String, Consumer> consumers = new HashMap<>();
        private final Map<String, String> groupTopics = new HashMap<>();
        private final Map<String, Map<TopicPartition, OffsetKey>> assignments = new HashMap<>();
        private final Map<OffsetKey, String> owners = new HashMap<>();
        private final Map<OffsetKey, Integer> committedOffsets = new HashMap<>();

        void createTopic(String name, int count) {
            Objects.requireNonNull(name);
            if (topics.putIfAbsent(name, new Topic(name, count)) != null)
                throw new IllegalArgumentException("Topic already exists");
        }

        private Topic topic(String name) {
            Topic t = topics.get(name);
            if (t == null)
                throw new NoSuchElementException("Unknown topic: " + name);
            return t;
        }

        int produce(String topicName, String key, String message) {
            Topic t = topic(topicName);
            Objects.requireNonNull(message);
            int partition = t.route(key);
            t.addItemToTopicAtPartition(partition, new Event(idGenerator.incrementAndGet(), message));
            return partition;
        }

        synchronized void register(Consumer c) {
            if (consumers.putIfAbsent(c.name, c) != null)
                throw new IllegalArgumentException("Duplicate consumer");
        }

        private void validateUnassigned(Consumer c) {
            if (consumers.get(c.name) != c || assignments.containsKey(c.name))
                throw new IllegalStateException("Consumer unknown or already assigned");
        }

        private void assign(Consumer c, Partition p, OwnerType type, String ownerId) {
            OffsetKey key = new OffsetKey(type, ownerId, p.identity);
            assignments.get(c.name).put(p.identity, key);
            owners.put(key, c.name);
            committedOffsets.putIfAbsent(key, 0);
        }

        synchronized TopicAssignment bindConsumerToTopic(Consumer c, String topicName) {
            Topic t = topic(topicName);
            validateUnassigned(c);
            assignments.put(c.name, new HashMap<>());
            Set<Partition> partitions = Set.copyOf(t.getPartitions());
            for (Partition p : partitions)
                assign(c, p, OwnerType.INDEPENDENT_CONSUMER, c.name);
            return new TopicAssignment(t, Map.of(c, partitions));
        }

        synchronized TopicAssignment bindConsumerGroupToTopic(ConsumerGroup group, String topicName) {
            Topic t = topic(topicName);
            if (groupTopics.containsKey(group.name))
                throw new IllegalStateException("Group already bound");
            for (Consumer c : group.consumers)
                validateUnassigned(c);
            groupTopics.put(group.name, topicName);
            Map<Consumer, Set<Partition>> map = new LinkedHashMap<>();
            for (Consumer c : group.consumers) {
                assignments.put(c.name, new HashMap<>());
                map.put(c, new LinkedHashSet<>());
            }
            int i = 0;
            for (Partition p : t.getPartitions()) {
                Consumer c = group.consumers.get(i++ % group.consumers.size());
                assign(c, p, OwnerType.CONSUMER_GROUP, group.name);
                map.get(c).add(p);
            }
            map.replaceAll((c, ps) -> Set.copyOf(ps));
            return new TopicAssignment(t, Map.copyOf(map));
        }

        private OffsetKey validateOwnership(Consumer c, TopicPartition p) {
            OffsetKey key = assignments.getOrDefault(c.name, Map.of()).get(p);
            if (consumers.get(c.name) != c || key == null || !c.name.equals(owners.get(key)))
                throw new IllegalArgumentException("Partition not assigned to consumer");
            return key;
        }

        synchronized int committed(Consumer c, TopicPartition p) {
            return committedOffsets.get(validateOwnership(c, p));
        }

        Optional<Event> poll(Consumer c, TopicPartition p, int offset) {
            synchronized (this) {
                validateOwnership(c, p);
            }
            // Safe outside monitor because MVP assignments never change.
            return topic(p.topicName()).getPartition(p.partitionId()).poll(offset);
        }

        synchronized void commit(Consumer c, TopicPartition p, int nextOffset, int readPosition) {
            OffsetKey key = validateOwnership(c, p);
            if (nextOffset < committedOffsets.get(key) || nextOffset > readPosition)
                throw new IllegalArgumentException("Invalid commit");
            committedOffsets.put(key, nextOffset);
        }
    }

    enum ProducerState {
        Available, Occupied
    }

    static class Producer {
        private final KafkaService kafkaService;
        private final String producerId = UUID.randomUUID().toString();
        private final AtomicReference<ProducerState> state = new AtomicReference<>(ProducerState.Available);

        Producer(KafkaService service) {
            kafkaService = service;
        }

        int produce(String topic, String key, String message) {
            return kafkaService.produce(topic, key, message);
        }

        boolean claim() {
            return state.compareAndSet(ProducerState.Available, ProducerState.Occupied);
        }

        void release() {
            state.set(ProducerState.Available);
        }
    }

    static class ProducerService {
        private final Map<String, Producer> producers = new ConcurrentHashMap<>();

        void addProducer(Producer p) {
            if (producers.putIfAbsent(p.producerId, p) != null)
                throw new IllegalArgumentException("Duplicate producer");
        }

        int produce(String topic, String key, String message) {
            for (Producer p : producers.values()) {
                if (!p.claim())
                    continue;
                try {
                    return p.produce(topic, key, message);
                } finally {
                    p.release();
                }
            }
            throw new IllegalStateException("No producer available; retry later");
        }
    }

    static class Consumer {
        private final String name;
        private final KafkaService kafkaService;
        private final Map<TopicPartition, OffsetRead> offsetReads = new HashMap<>();

        Consumer(String name, KafkaService service) {
            this.name = Objects.requireNonNull(name);
            kafkaService = service;
        }

        synchronized void assignPartitions(Set<Partition> partitions) {
            for (Partition p : partitions) {
                int offset = kafkaService.committed(this, p.identity);
                offsetReads.put(p.identity, new OffsetRead(p.identity, offset));
            }
        }

        private OffsetRead position(TopicPartition p) {
            OffsetRead read = offsetReads.get(p);
            if (read == null)
                throw new IllegalArgumentException("Partition not assigned");
            return read;
        }

        synchronized Optional<Event> poll(TopicPartition p) {
            OffsetRead read = position(p);
            Optional<Event> event = kafkaService.poll(this, p, read.offset());
            if (event.isPresent())
                offsetReads.put(p, new OffsetRead(p, read.offset() + 1));
            return event;
        }

        // Caller acknowledges that every message before nextOffset was processed.
        synchronized void commit(TopicPartition p, int nextOffset) {
            kafkaService.commit(this, p, nextOffset, position(p).offset());
        }

        synchronized Set<TopicPartition> assignedPartitions() {
            return Set.copyOf(offsetReads.keySet());
        }

        synchronized int readPosition(TopicPartition p) {
            return position(p).offset();
        }
    }

    static class ConsumerGroup {
        private final String name;
        private final List<Consumer> consumers;

        ConsumerGroup(String name, List<Consumer> consumers) {
            this.name = Objects.requireNonNull(name);
            this.consumers = List.copyOf(consumers);
            if (consumers.isEmpty() || new HashSet<>(consumers).size() != consumers.size())
                throw new IllegalArgumentException("Group must contain distinct consumers");
        }
    }

    static class ConsumerService {
        private final Map<String, Consumer> consumers = new ConcurrentHashMap<>();
        private final KafkaService kafkaService;

        ConsumerService(KafkaService service) {
            kafkaService = service;
        }

        synchronized String registerConsumer(String name) {
            if (!consumers.containsKey(name)) {
                Consumer c = new Consumer(name, kafkaService);
                kafkaService.register(c);
                consumers.put(name, c);
            }
            return name;
        }

        Consumer consumer(String name) {
            Consumer c = consumers.get(name);
            if (c == null)
                throw new NoSuchElementException("Unknown consumer");
            return c;
        }

        void bindConsumerToTopic(String name, String topic) {
            Consumer c = consumer(name);
            synchronized (c) {
                TopicAssignment a = kafkaService.bindConsumerToTopic(c, topic);
                c.assignPartitions(a.consumerMap().get(c));
            }
        }

        void bindConsumerGroupToTopics(String group, List<String> names, String topic) {
            ConsumerGroup g = new ConsumerGroup(group, names.stream().map(this::consumer).toList());
            TopicAssignment a = kafkaService.bindConsumerGroupToTopic(g, topic);
            a.consumerMap().forEach(Consumer::assignPartitions);
        }
    }

    static class ApplicationService {
        private final KafkaService kafkaService = new KafkaService();
        private final ConsumerService consumerService = new ConsumerService(kafkaService);
        private final ProducerService producerService = new ProducerService();

        void createTopic(String topic, int count) {
            kafkaService.createTopic(topic, count);
        }

        void registerProducer() {
            producerService.addProducer(new Producer(kafkaService));
        }

        int produce(String topic, String key, String message) {
            return producerService.produce(topic, key, message);
        }

        String registerConsumer(String name) {
            return consumerService.registerConsumer(name);
        }

        void subscribe(String consumer, String topic) {
            consumerService.bindConsumerToTopic(consumer, topic);
        }

        void subscribeGroup(String group, List<String> names, String topic) {
            consumerService.bindConsumerGroupToTopics(group, names, topic);
        }

        Optional<Event> poll(String consumer, String topic, int partition) {
            return consumerService.consumer(consumer).poll(new TopicPartition(topic, partition));
        }

        void commit(String consumer, String topic, int partition, int nextOffset) {
            consumerService.consumer(consumer).commit(new TopicPartition(topic, partition), nextOffset);
        }
    }

    static void check(boolean condition) {
        if (!condition)
            throw new AssertionError();
    }

    static void rejects(Runnable r) {
        try {
            r.run();
        } catch (IllegalArgumentException | IllegalStateException | NoSuchElementException expected) {
            return;
        }
        throw new AssertionError("Expected rejection");
    }

    public static void main(String[] args) throws Exception {
        ApplicationService app = new ApplicationService();
        app.createTopic("orders", 2);
        app.createTopic("payments", 1);
        app.registerProducer();
        app.registerProducer();
        check(app.produce("orders", null, "M0") == 0);
        check(app.produce("orders", null, "P1") == 1);
        check(app.produce("orders", null, "") == 0);
        for (String c : List.of("C1", "C2", "C3", "C4"))
            app.registerConsumer(c);
        app.subscribeGroup("G1", List.of("C1", "C2"), "orders");
        app.subscribeGroup("G2", List.of("C3"), "orders");
        app.subscribe("C4", "orders");
        check(app.poll("C1", "orders", 0).orElseThrow().message().equals("M0"));
        check(app.poll("C1", "orders", 0).orElseThrow().message().isEmpty());
        check(app.poll("C1", "orders", 0).isEmpty());
        check(app.produce("orders", null, "M2") == 1); // RR continues
        check(app.produce("orders", null, "M3") == 0);
        check(app.poll("C1", "orders", 0).orElseThrow().message().equals("M3"));
        app.commit("C1", "orders", 0, 3);
        rejects(() -> app.commit("C1", "orders", 0, 4));
        rejects(() -> app.commit("C1", "orders", 0, 2));
        rejects(() -> app.poll("C1", "orders", 1));
        rejects(() -> app.kafkaService.poll(app.consumerService.consumer("C1"), new TopicPartition("orders", 1), 0));
        check(app.poll("C3", "orders", 0).orElseThrow().message().equals("M0"));
        check(app.poll("C4", "orders", 0).orElseThrow().message().equals("M0"));
        rejects(() -> app.subscribeGroup("G1", List.of("C1"), "payments"));
        rejects(() -> app.produce("missing", null, "bad"));
        check(app.produce("payments", "key", "ok") == 0);
        check(app.produce("orders", "same", "a") == app.produce("orders", "same", "b"));
        // Concurrent append and fetch on the same partition, using distinct producers.
        app.registerConsumer("reader");
        app.subscribe("reader", "payments");
        Producer p1 = new Producer(app.kafkaService), p2 = new Producer(app.kafkaService);
        try (ExecutorService pool = Executors.newFixedThreadPool(3)) {
            Future<?> a = pool.submit(() -> {
                for (int i = 0; i < 500; i++)
                    p1.produce("payments", null, "a" + i);
            });
            Future<?> b = pool.submit(() -> {
                for (int i = 0; i < 500; i++)
                    p2.produce("payments", null, "b" + i);
            });
            Future<Set<Long>> r = pool.submit(() -> {
                Set<Long> ids = new HashSet<>();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (ids.size() < 1001 && System.nanoTime() < deadline) {
                    app.poll("reader", "payments", 0).ifPresent(e -> check(ids.add(e.id())));
                    Thread.yield();
                }
                return ids;
            });
            a.get();
            b.get();
            check(r.get().size() == 1001);
        }
        System.out.println("All MVP smoke tests passed");
    }
}
