// Kafka helpers. Kafka is a log, not a work queue: messages stay after they are read, and each
// consumer group keeps its own position (offset) in every partition.
import { KafkaJS } from "@confluentinc/kafka-javascript";

// Partitions of DELIVERY_RESULTS_TOPIC (see messages.ts). The topic name lives in messages.ts so
// the worker can use it without loading the native Kafka client.
export const DELIVERY_RESULTS_PARTITIONS = 8;

// `brokers` is a comma-separated list, as in KAFKA_BROKERS ("host1:9092,host2:9092").
export function kafkaClient(brokers: string, clientId: string): KafkaJS.Kafka {
  return new KafkaJS.Kafka({
    kafkaJS: { brokers: brokers.split(",").map((broker) => broker.trim()), clientId },
  });
}

// Creates the topic if it is missing, and returns once the broker reports it. An existing topic
// with another partition count fails fast: partitions can only grow, and growing them moves keys
// to other partitions, breaking their order.
//
// Kafka confirms a creation before every broker knows the topic: for a moment its metadata
// answers "unknown topic". This client has no waitForLeaders option, so the metadata is polled
// until the topic shows up. That covers a topic just created here, and one another process
// created a moment ago (publisher and metrics starting together on a fresh cluster).
export async function ensureTopic(
  admin: KafkaJS.Admin,
  topic: string,
  partitions: number,
  options: { retryMs?: number; timeoutMs?: number } = {},
): Promise<void> {
  await admin.createTopics({ topics: [{ topic, numPartitions: partitions }] });
  const actual = await visiblePartitionCount(admin, topic, options.retryMs ?? 100, options.timeoutMs ?? 5000);
  if (actual !== partitions) {
    throw new Error(`Topic ${topic} has ${actual} partitions, expected ${partitions}`);
  }
}

const UNKNOWN_TOPIC_CODES = new Set<unknown>([
  KafkaJS.ErrorCodes.ERR_UNKNOWN_TOPIC_OR_PART, // reported by the broker
  KafkaJS.ErrorCodes.ERR__UNKNOWN_TOPIC, // reported by the client's own metadata cache
]);

function isUnknownTopic(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && UNKNOWN_TOPIC_CODES.has(error.code);
}

// Retries only "unknown topic" (and a topic listed with no partitions yet, which no real topic
// has); any other error, or the timeout, goes to the caller.
async function visiblePartitionCount(admin: KafkaJS.Admin, topic: string, retryMs: number, timeoutMs: number): Promise<number> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    let count: number | null = null;
    try {
      const [metadata] = await admin.fetchTopicMetadata({ topics: [topic] });
      count = metadata?.partitions.length ?? 0;
    } catch (error) {
      if (!isUnknownTopic(error) || Date.now() >= deadline) throw error;
    }
    if (count !== null && (count > 0 || Date.now() >= deadline)) return count;
    await new Promise((resolve) => setTimeout(resolve, retryMs));
  }
}
