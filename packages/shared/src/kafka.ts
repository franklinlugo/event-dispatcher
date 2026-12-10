// Kafka helpers. Kafka is a log, not a work queue: messages stay after they are read, and each
// consumer group keeps its own position (offset) in every partition.
import { KafkaJS } from "@confluentinc/kafka-javascript";

// Every delivery attempt result is published here (Phase 3). Messages are keyed by tenant, so one
// tenant's results stay in one partition and keep their order.
export const DELIVERY_RESULTS_TOPIC = "delivery.results";
export const DELIVERY_RESULTS_PARTITIONS = 8;

// `brokers` is a comma-separated list, as in KAFKA_BROKERS ("host1:9092,host2:9092").
export function kafkaClient(brokers: string, clientId: string): KafkaJS.Kafka {
  return new KafkaJS.Kafka({
    kafkaJS: { brokers: brokers.split(",").map((broker) => broker.trim()), clientId },
  });
}

// Creates the topic if it is missing. An existing topic with another partition count fails fast:
// partitions can only grow, and growing them moves keys to other partitions, breaking their order.
export async function ensureTopic(admin: KafkaJS.Admin, topic: string, partitions: number): Promise<void> {
  const created = await admin.createTopics({ topics: [{ topic, numPartitions: partitions }] });
  if (created) return;

  const [metadata] = await admin.fetchTopicMetadata({ topics: [topic] });
  const actual = metadata?.partitions.length ?? 0;
  if (actual !== partitions) {
    throw new Error(`Topic ${topic} has ${actual} partitions, expected ${partitions}`);
  }
}
