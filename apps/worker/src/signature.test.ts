import { describe, expect, it } from "vitest";
import { signWebhook } from "./signature.ts";

describe("signWebhook", () => {
  // Known vector from the Standard Webhooks ecosystem: any compliant verifier accepts it.
  it("produces the Standard Webhooks v1 signature for a known vector", () => {
    const headers = signWebhook({
      id: "msg_p5jXN8AQM9LWM0D4loKWxJek",
      timestamp: 1614265330,
      body: '{"test": 2432232314}',
      secret: "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
    });

    expect(headers).toEqual({
      "webhook-id": "msg_p5jXN8AQM9LWM0D4loKWxJek",
      "webhook-timestamp": "1614265330",
      "webhook-signature": "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
    });
  });

  it("changes the signature when the body, the id, or the timestamp changes", () => {
    const base = { id: "msg_1", timestamp: 1614265330, body: '{"a":1}', secret: "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw" };
    const signature = (input: typeof base) => signWebhook(input)["webhook-signature"];

    const original = signature(base);
    expect(signature({ ...base, body: '{"a":2}' })).not.toBe(original);
    expect(signature({ ...base, id: "msg_2" })).not.toBe(original);
    expect(signature({ ...base, timestamp: base.timestamp + 1 })).not.toBe(original);
  });

  it("changes the signature when the secret changes", () => {
    const input = { id: "msg_1", timestamp: 1614265330, body: '{"a":1}' };

    expect(signWebhook({ ...input, secret: "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw" })["webhook-signature"]).not.toBe(
      signWebhook({ ...input, secret: "whsec_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" })["webhook-signature"],
    );
  });
});
