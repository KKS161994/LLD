Design and implement an in-memory message broker that allows 
producers to publish messages and consumers to consume them reliably.




ID	Requirement	Description
FR1	Topic management	Create and maintain multiple topics.
FR2	Partition management	Each topic contains a fixed number of partitions, specified during topic creation.
FR3	Multiple producers	Multiple producers can publish messages to multiple topics concurrently.
FR4	Message routing	Route messages to partitions deterministically using the partition key. Use round-robin when no key is provided.
FR5	Consumer groups	Support multiple consumer groups, each containing multiple consumers.
FR6	Topic subscription	Each consumer group can subscribe to multiple topics.
FR7	Partition assignment	The broker assigns partitions to consumers within a consumer group.
FR8	Message consumption	Consumers fetch messages from their assigned partitions.
FR9	Offset management	Maintain committed offsets independently for each consumer group, topic and partition.
FR10	Consumer failure	Support explicit consumer failure or disconnection.
FR11	Consumer rebalancing	Redistribute partition ownership when a consumer joins, leaves or fails.
FR12	Consumption recovery	After rebalancing, consumption resumes from the last committed offset.


Topic
partition
List<>[partition size]

1. P0 — Functional requirements
ID	Requirement	Description
FR1	Topic creation	Create and maintain multiple topics.
FR2	Partition creation	Each topic has a fixed number of partitions, specified during topic creation.
FR3	Multiple producers	Multiple producers can publish messages to multiple topics concurrently.
FR4	Message routing	Route messages using the partition key. If no key is provided, use round-robin.
FR5	Consumer groups	Create multiple consumer groups, each containing multiple consumers.
FR6	Group subscription	A consumer group can subscribe to multiple topics. All its members inherit those subscriptions.
FR7	Independent consumers	Consumers outside a group can independently subscribe to multiple topics.
FR8	Partition assignment	The broker assigns partitions to consumers within a group.
FR9	Message consumption	Consumers pull one message at a time from their assigned partitions.
FR10	Manual offset commit	Consumers explicitly commit offsets after successful processing.
FR11	Consumer failure	Support explicit consumer failure or disconnection.
FR12	Consumer rebalancing	Redistribute partition assignments when a consumer joins, leaves or fails.
FR13	Consumption recovery	Resume consumption from the committed position after failure or rebalancing.
FR14	Message retention	Retain all published messages in memory, regardless of consumption.

2. P0 — Consumption semantics
Property	Decision
Delivery guarantee	At-least-once
Producer mechanism	Push
Consumer mechanism	Pull
Fetch size	Single message
Offset commit	Manual
Initial offset	0
Empty partition	Return empty immediately
Message ordering	Partition-level append order
Cross-partition ordering	Not guaranteed
Message deletion after consumption	No
Failure detection	Explicit notification
Partition count	Fixed

At-least-once is the proposed correction to your original exactly-once requirement. Exactly-once business processing requires coordination with consumer-side processing, which is outside our current scope.

Event
id
message


Topic
Partitions 





ProducerService
produceMessage



class TopicService
createTopic


Topic
produceMessage
partitions:List<Event>

class KafkaService
List<Topic>
List


