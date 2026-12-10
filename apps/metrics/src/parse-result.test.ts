import { describe, expect, it } from "vitest";
import { parseResult } from "./parse-result.ts";
import { result } from "./test-helpers.ts";

const encode = (value: unknown) => Buffer.from(JSON.stringify(value));

describe("parseResult", () => {
  it("accepts a valid result message", () => {
    const message = result({ succeeded: false, statusCode: null, error: "timeout", deliveryStatus: "retrying" });

    expect(parseResult(encode(message))).toEqual(message);
  });

  it.each([
    ["an empty message", null],
    ["broken JSON", Buffer.from("{not json")],
    ["a JSON value that is not an object", encode([1, 2])],
    ["a missing field", encode({ ...result(), endpointId: undefined })],
    ["a field of the wrong type", encode({ ...result(), attemptNumber: "1" })],
    ["an unknown delivery status", encode({ ...result(), deliveryStatus: "pending" })],
    ["a tenant id that is not a UUID", encode({ ...result(), tenantId: "tenant-1" })],
    ["an endpoint id that is not a UUID", encode({ ...result(), endpointId: "endpoint-1" })],
    ["an invalid attempt time", encode({ ...result(), attemptedAt: "yesterday" })],
    ["a negative duration", encode({ ...result(), durationMs: -1 })],
  ])("rejects %s", (_name, value) => {
    expect(parseResult(value)).toBeNull();
  });
});
