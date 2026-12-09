import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { DELIVERY_SHARD_COUNT, shardRoutingKey, tenantShard } from "./messages.ts";

describe("tenantShard", () => {
  it("always puts a tenant in the same shard", () => {
    const tenantId = randomUUID();

    expect(tenantShard(tenantId)).toBe(tenantShard(tenantId));
  });

  it("spreads tenants over every shard", () => {
    const counts = Array<number>(DELIVERY_SHARD_COUNT).fill(0);
    for (let i = 0; i < 4000; i++) {
      const shard = tenantShard(randomUUID());
      expect(Number.isInteger(shard) && shard >= 0 && shard < DELIVERY_SHARD_COUNT).toBe(true);
      counts[shard] = (counts[shard] ?? 0) + 1;
    }
    // 500 expected per shard; a hash that ignored part of the id would leave shards near empty.
    for (const count of counts) expect(count).toBeGreaterThan(350);
  });

  it("honors a custom shard count", () => {
    for (let i = 0; i < 100; i++) expect(tenantShard(randomUUID(), 2)).toBeLessThan(2);
  });
});

describe("shardRoutingKey", () => {
  it("names the shard after the delivery routing key", () => {
    expect(shardRoutingKey(3)).toBe("delivery.requested.3");
  });
});
