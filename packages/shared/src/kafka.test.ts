import { randomUUID } from "node:crypto";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { requiredEnv } from "./config.ts";
import { ensureTopic, kafkaClient } from "./kafka.ts";

// Every topic in this file gets a unique name, so tests never touch the development topics.
const kafka = kafkaClient(requiredEnv("KAFKA_BROKERS"), "shared-test");
let admin: KafkaJS.Admin;
const createdTopics: string[] = [];

function testTopic(): string {
  const topic = `test.kafka.${randomUUID()}`;
  createdTopics.push(topic);
  return topic;
}

async function partitionCount(topic: string): Promise<number> {
  const [metadata] = await admin.fetchTopicMetadata({ topics: [topic] });
  return metadata?.partitions.length ?? 0;
}

beforeAll(async () => {
  admin = kafka.admin();
  await admin.connect();
});

afterAll(async () => {
  if (createdTopics.length > 0) await admin.deleteTopics({ topics: createdTopics });
  await admin.disconnect();
});

describe("ensureTopic", () => {
  it("creates the topic with the requested number of partitions", async () => {
    const topic = testTopic();

    await ensureTopic(admin, topic, 4);

    expect(await partitionCount(topic)).toBe(4);
  });

  it("is safe to call again when the topic already exists", async () => {
    const topic = testTopic();
    await ensureTopic(admin, topic, 4);

    await expect(ensureTopic(admin, topic, 4)).resolves.toBeUndefined();
    expect(await partitionCount(topic)).toBe(4);
  });

  it("fails when the existing topic has a different number of partitions", async () => {
    const topic = testTopic();
    await ensureTopic(admin, topic, 2);

    await expect(ensureTopic(admin, topic, 4)).rejects.toThrow(
      `Topic ${topic} has 2 partitions, expected 4`,
    );
  });
});

describe("produce and consume", () => {
  it("delivers a produced message to a consumer group reading from the beginning", async () => {
    const topic = testTopic();
    await ensureTopic(admin, topic, 2);

    const producer = kafka.producer();
    await producer.connect();
    await producer.send({ topic, messages: [{ key: "tenant-1", value: "hello kafka" }] });
    await producer.disconnect();

    const consumer = kafka.consumer({ kafkaJS: { groupId: `test.${randomUUID()}`, fromBeginning: true } });
    await consumer.connect();
    await consumer.subscribe({ topics: [topic] });
    try {
      const received = await new Promise<{ key: string; value: string }>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("No message within 20s")), 20_000);
        void consumer.run({
          eachMessage: async ({ message }) => {
            clearTimeout(timer);
            resolve({ key: message.key?.toString() ?? "", value: message.value?.toString() ?? "" });
          },
        });
      });

      expect(received).toEqual({ key: "tenant-1", value: "hello kafka" });
    } finally {
      await consumer.disconnect();
    }
  }, 30_000);
});

// Right after a topic is created, the broker may not know it yet: Kafka answers "unknown topic"
// for a few milliseconds. That window cannot be forced on the real broker, so these tests use a
// fake admin.
describe("ensureTopic while the topic's metadata propagates", () => {
  const unknownTopic = () =>
    Object.assign(new Error("Broker: Unknown topic or partition"), { code: KafkaJS.ErrorCodes.ERR_UNKNOWN_TOPIC_OR_PART });
  const fast = { retryMs: 1, timeoutMs: 100 };

  // Answers every metadata request with the next entry: an error to throw, or a partition count.
  function fakeAdmin(answers: (Error | number)[], created = true) {
    const calls = { fetchTopicMetadata: 0 };
    const fake = {
      createTopics: async () => created,
      fetchTopicMetadata: async ({ topics }: { topics: string[] }) => {
        calls.fetchTopicMetadata++;
        const answer = answers.length > 1 ? answers.shift() : answers[0];
        if (answer instanceof Error) throw answer;
        return [{ name: topics[0] ?? "", partitions: Array.from({ length: answer ?? 0 }, (_, partitionId) => ({ partitionId })) }];
      },
    } as unknown as KafkaJS.Admin;
    return { fake, calls };
  }

  it("waits until a topic it just created is visible", async () => {
    const { fake, calls } = fakeAdmin([unknownTopic(), unknownTopic(), 4]);

    await expect(ensureTopic(fake, "t", 4, fast)).resolves.toBeUndefined();
    expect(calls.fetchTopicMetadata).toBe(3);
  });

  it("waits when another process just created the topic", async () => {
    const { fake, calls } = fakeAdmin([unknownTopic(), 0, 4], false);

    await expect(ensureTopic(fake, "t", 4, fast)).resolves.toBeUndefined();
    expect(calls.fetchTopicMetadata).toBe(3);
  });

  it("still fails fast on a partition mismatch once the topic is visible", async () => {
    const { fake } = fakeAdmin([unknownTopic(), 2], false);

    await expect(ensureTopic(fake, "t", 4, fast)).rejects.toThrow("Topic t has 2 partitions, expected 4");
  });

  it("gives up with the broker's error when the topic never becomes visible", async () => {
    const { fake } = fakeAdmin([unknownTopic()]);

    await expect(ensureTopic(fake, "t", 4, fast)).rejects.toThrow("Unknown topic or partition");
  });

  it("does not retry other errors", async () => {
    const { fake, calls } = fakeAdmin([new Error("Broker: Not authorized"), 4]);

    await expect(ensureTopic(fake, "t", 4, fast)).rejects.toThrow("Not authorized");
    expect(calls.fetchTopicMetadata).toBe(1);
  });
});
