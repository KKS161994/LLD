package kafka;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import kafka.Solution.ConsumerGroup;

/**
 * 
 * FR1 Topic management Create multiple topics with a fixed number of
 * partitions.
 * FR2 Multiple producers Any producer can publish to any existing topic.
 * FR3 Message routing Key-based partition selection; round-robin when no key is
 * provided.
 * FR4 Message storage Append messages to partitions without deleting consumed
 * messages.
 * FR5 Consumer groups Support multiple consumer groups with multiple consumers
 * in each group.
 * FR6 Topic subscription Each consumer group subscribes to one topic.
 * FR7 Partition assignment Statically distribute partitions among consumers
 * within a group.
 * FR8 Message consumption Consumer pulls one message from a specified assigned
 * partition.
 * FR9 Offset management Maintain independent offsets per consumer group and
 * partition.
 * FR10 Manual commit Consumer explicitly commits its offset after processing.
 */

class Solution {

    /**
     * s InnerSostaint id, String messagetic
     */
    static record Event(int id, String message) {
    }

    static class Partition {
        private final String topicId;
        private final int id;
        private final Map<Integer, Event> events;
        private final AtomicInteger idGenerator;
        private final Object lock;

        Partition(String topicId, int id) {
            this.events = new HashMap<>();
            this.lock = new Object();
            this.idGenerator = new AtomicInteger();
            this.id = id;
            idGenerator.set(-1);
            this.topicId = topicId;
        }

        public void add(int id, String event) {
            synchronized (lock) {
                this.events.put(idGenerator.incrementAndGet(), new Event(id, event));
            }
        }

        public String poll(int offset) {
            synchronized (lock) {
                return events.containsKey(offset) ? events.get(offset).message : "";
            }
        }
    }

    static class Topic {
        private final String name;
        private final Map<Integer, Partition> partitions;
        private final Object lock;
        private final int size;

        Topic(String name, int n) {
            this.name = name;
            this.partitions = new ConcurrentHashMap<>();
            this.lock = new Object();
            this.size = n;
            configurePartition(n);
        }

        private void configurePartition(int n) {
            Partition partition;
            for (int i = 0; i < n; i++) {
                partition = new Partition(name, i);
                partitions.put(partition.id, partition);
            }
        }

        public Partition getPartition(int key) {
            validatePartition(key);
            return partitions.get(key);
        }

        public List<Partition> getPartitions() {

            return partitions.values().stream().toList();
        }

        public Object getLock() {
            return lock;
        }

        public void addItemToTopicAtPartition(int partition, int id, String event) {
            Partition tempPartition;
            synchronized (lock) {
                validatePartition(partition);
                tempPartition = partitions.get(partition);
            }
            synchronized (tempPartition.lock) {
                tempPartition.add(id, event);
            }
        }

        public void validatePartition(int key) {
            if (key < 0 || key >= size)
                throw new IllegalArgumentException("Key exceeding partition size");
        }
    }

    static class TopicAssignment {
        Topic topic;
        Map<Consumer, Set<Partition>> consumerMap;

        TopicAssignment(Topic topic, Map<Consumer, Set<Partition>> mapping) {
            this.topic = topic;
            this.consumerMap = mapping;
        }
    }

    static enum OwnerType {
        CONSUMER_GROUP,
        INDEPENDENT_CONSUMER
    }

    record OffsetKey(
            OwnerType ownerType,
            String ownerId,
            Partition partition) {
    }

    static class KafkaService {
        private final Map<String, Topic> topics;
        private Object lock;
        private final AtomicInteger idGenerator;
        private Map<String, Set<Consumer>> topicToConsumer;
        private Map<String, Set<String>> topicToConsumerId;
        private Map<String, Set<ConsumerGroup>> topicToConsumerGroup;
        private final Map<OffsetKey, Integer> committedOffsets = new ConcurrentHashMap<>();

        KafkaService() {
            this.topics = new ConcurrentHashMap<>();
            this.lock = new Object();
            idGenerator = new AtomicInteger();
            idGenerator.set(0);
            this.topicToConsumer = new ConcurrentHashMap<>();
            this.topicToConsumerGroup = new ConcurrentHashMap<>();
            this.topicToConsumerId = new ConcurrentHashMap<>();
        }

        int creeateTopic(String topic, int partitionCount) throws IllegalAccessException {
            synchronized (lock) {
                if (topics.containsKey(topic))
                    throw new IllegalAccessException("Topic already exist");
                Topic newTopic = new Topic(topic, partitionCount);
                topics.put(topic, newTopic);
                return 1;
            }
        }

        public int produce(String topicName, int partitionKey, String event) throws IllegalAccessException {
            Topic topic;
            synchronized (lock) {
                if (!topics.containsKey(topicName))
                    throw new IllegalAccessException("Topic already exist");

                topic = topics.get(topicName);
            }

            topic.addItemToTopicAtPartition(partitionKey, idGenerator.incrementAndGet(), event);
            return 1;

        }

        String poll(String consumerId, String topicName, int partitionId, int offset) {
            Topic topic;
            synchronized (lock) {
                if (!topics.containsKey(topicName) || !topicToConsumerId.containsKey(topicName) ||
                        !topicToConsumerId.get(topicName).contains(consumerId))
                    throw new IllegalArgumentException(" Incorrect access ");

                topic = topics.get(topicName);
                return topic.getPartition(partitionId).poll(offset);
            }

        }

        public TopicAssignment bindConsumerToTopic(Consumer consumer, String topicName) {
            Topic topic;
            synchronized (lock) {
                validateTopic(topicName);
                this.topicToConsumer.computeIfAbsent(topicName, k -> new HashSet<Consumer>()).add(consumer);
                topic = topics.get(topicName);

            }
            synchronized (topic.getLock()) {
                Map<Consumer, Set<Partition>> map = new HashMap<>();
                Set<Partition> partitions = new HashSet<>();
                partitions.addAll(topic.getPartitions());
                OffsetKey offsetKey;
                for (Partition partition : partitions) {
                    offsetKey = new OffsetKey(OwnerType.INDEPENDENT_CONSUMER, consumer.name, partition);
                    committedOffsets.putIfAbsent(offsetKey, 0);
                }
                topicToConsumerId.computeIfAbsent(topicName, k -> new HashSet<String>()).add(consumer.name);
                map.put(consumer, partitions);
                return new TopicAssignment(topic, map);
            }

        }

        public TopicAssignment bindConsumerGroupToTopic(ConsumerGroup consumer, String topicName) {
            Topic topic;
            synchronized (lock) {
                validateTopic(topicName);
                this.topicToConsumerGroup.computeIfAbsent(topicName, k -> new HashSet<ConsumerGroup>()).add(consumer);
                topic = topics.get(topicName);
            }

            synchronized (topic.getLock()) {
                return new TopicAssignment(topic, getPartitionToConsumerMap(topic, consumer));
            }
        }

        private Map<Consumer, Set<Partition>> getPartitionToConsumerMap(Topic topic, ConsumerGroup consumerGroup) {
            Map<Consumer, Set<Partition>> map = new HashMap<>();

            List<Partition> partitions = topic.getPartitions();
            List<Consumer> consumers = consumerGroup.consumers;

            int max = consumers.size();
            int counter = -1;
            OffsetKey offsetKey;
            for (Partition partition : partitions) {

                counter = (counter + 1) % max;
                Consumer consumer = consumers.get(counter);
                topicToConsumerId.computeIfAbsent(topic.name, k -> new HashSet<>()).add(consumer.name);
                offsetKey = new OffsetKey(OwnerType.CONSUMER_GROUP, consumerGroup.name, partition);
                committedOffsets.putIfAbsent(offsetKey, 0);
                map.computeIfAbsent(consumer, k -> new HashSet<>()).add(partition);
            }

            return map;

        }

        private void validateTopic(String topicName) {
            if (!topics.containsKey(topicName))
                throw new NoSuchElementException("sdjkhs");
        }

    }

    static enum ProducerState {
        Available,
        Occupied,
    }

    static class Producer {
        private final KafkaService kafkaService;
        private final Object lock;
        private AtomicReference<ProducerState> state;
        private final String producerId;

        Producer(KafkaService kafkaService) {
            this.producerId = UUID.randomUUID().toString();
            this.kafkaService = kafkaService;
            this.lock = new Object();
            this.state = new AtomicReference<>();
            this.state.set(ProducerState.Available);
        }

        public void produce(String topicName, int partitionKey, String event) throws IllegalAccessException {
            kafkaService.produce(topicName, partitionKey, event);
        }

        boolean release() {
            return this.state.compareAndSet(ProducerState.Occupied, ProducerState.Available);
        }

        boolean claim() {
            return this.state.compareAndSet(ProducerState.Available, ProducerState.Occupied);
        }
    }

    static class ProducerService {

        private Object lock;
        Map<String, Producer> producers;

        ProducerService(int n) {
            this.lock = new Object();
            this.producers = new ConcurrentHashMap<>();
        }

        public void produce(String topicName, int partitionKey, String event) throws IllegalAccessException {
            Producer producer;
            synchronized (lock) {
                if ((producer = getFirstAvailableProducer()) == null) {
                    throw new IllegalStateException("No producer available");
                }

            }

            synchronized (producer.lock) {
                producer.produce(topicName, partitionKey, event);
                producer.release();
            }

        }

        private Producer getFirstAvailableProducer() {
            synchronized (lock) {
                for (Producer producer : producers.values()) {
                    if (producer.claim()) {
                        return producer;
                    }
                }
            }
            return null;
        }

        public void addProducer(Producer producer) {
            if (producers.containsKey(producer.producerId))
                throw new IllegalArgumentException();
            synchronized (lock) {
                if (producers.containsKey(producer.producerId))
                    throw new IllegalArgumentException();
                producers.put(producer.producerId, producer);

            }

        }
    }

    static class OffsetRead {
        private final String topicName;
        private int partition, offset;

        OffsetRead(String topicName, int partition, int offset) {
            this.topicName = topicName;
            this.partition = partition;
            this.offset = offset;
        }

        public String getTopicName() {
            return topicName;
        }

        public int getOffset() {
            return offset;
        }

        public int getPartition() {
            return partition;
        }

        public void setOffset(int offset) {
            this.offset = offset;
        }
    }

    static class Consumer {
        Topic topic;
        int partition;
        String name;
        Map<Integer, OffsetRead> offsetReads;
        private Object lock;
        private final KafkaService kafkaService;

        Consumer(String name, KafkaService kafkaService) {
            this.name = name;
            this.lock = new Object();
            this.offsetReads = new ConcurrentHashMap<>();
            this.kafkaService = kafkaService;
        }

        void assignPArtions(Set<Partition> partitions) {
            for (Partition partition : partitions) {
                offsetReads.putIfAbsent(partition.id, new OffsetRead(partition.topicId, partition.id, 0));
            }

        }

        String poll(int partitionId) {

            if (!offsetReads.containsKey(partitionId))
                throw new IllegalArgumentException("No such partition connected to consumer");

            OffsetRead offsetRead = offsetReads.get(partitionId);
            String event = kafkaService.poll(name, offsetRead.topicName, partitionId, offsetRead.offset);
            offsetRead.setOffset(offsetRead.offset + 1);
            return event;

        }

        List<OffsetRead> getOffsetForPartition(int partition, String topicName) {
            return offsetReads.values().stream().toList();
        }

        public void udpate(String event) {
            System.out.print("Event receivwed " + event);
            // Skip commit
        }

        public Object getLock() {
            return lock;
        }
    }

    static class ConsumerGroup {
        String name;
        private final List<Consumer> consumers;

        ConsumerGroup(String name, List<Consumer> consumers) {
            this.name = name;
            this.consumers = consumers;
        }

        public List<Consumer> getConsumers() {
            return consumers;
        }
    }

    static class ConsumerService {
        private final Map<String, Consumer> consumers;
        private final Map<String, Consumer> consumerGroups;
        private final Object lock;

        private final KafkaService kafkaService;

        ConsumerService(KafkaService kafkaService) {
            consumers = new ConcurrentHashMap<>();
            consumerGroups = new ConcurrentHashMap<>();
            this.lock = new Object();
            this.kafkaService = kafkaService;
        }

        public String registerConsumer(String name) {
            consumers.putIfAbsent(name, new Consumer(name, kafkaService));
            return consumers.get(name).name;
        }

        public void bindConsumerToTopic(String consumerName, String topicName) {
            TopicAssignment topicAssignment;
            Consumer consumer;
            synchronized (lock) {
                if (!consumers.containsKey(consumerName))
                    throw new IllegalArgumentException("Consumer dont exist");
                consumer = consumers.get(consumerName);
                topicAssignment = kafkaService.bindConsumerToTopic(consumer, topicName);
            }
            synchronized (consumer.getLock()) {
                // for(Consumer consumer)
                consumer.assignPArtions(topicAssignment.consumerMap.get(consumer));
            }
        }

        public void bindConsumerGroupToTopics(ConsumerGroup consumerGroup, String topicName) {
            if (consumerGroup.consumers.isEmpty())
                throw new IllegalStateException("Consumer group " + consumerGroup + " has no consumers");
            TopicAssignment topicAssignment = kafkaService.bindConsumerGroupToTopic(consumerGroup, topicName);

            for (Map.Entry<Consumer, Set<Partition>> entry : topicAssignment.consumerMap.entrySet()) {
                Consumer consumer = entry.getKey();
                consumer.assignPArtions(entry.getValue());
            }

        }

        public void accessPartition(Topic topic, int partion, int offset) {

        }

    }

    static class ApplicationService {
        private final KafkaService kafkaService;
        private final ConsumerService consumerService;

        ApplicationService() {
            this.kafkaService = new KafkaService();
            this.consumerService = new ConsumerService(kafkaService);
        }

        public String registerConsumer(String name) {
            return consumerService.registerConsumer(name);

        }

    }
    // stati
    /***
     * 
     * 
     * 
     * Topic
     * Partitions
     * 
     * 
     * 
     * 
     * 
     * ProducerService
     * produceMessage
     * 
     * 
     * 
     * class TopicService
     * createTopic
     * 
     * 
     * Topic
     * produceMessage
     * partitions:List<Event>
     * 
     * class KafkaService
     * List<Topic>
     * List
     * 
     * 
     * 
     */
}