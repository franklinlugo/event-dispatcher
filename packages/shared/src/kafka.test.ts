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
