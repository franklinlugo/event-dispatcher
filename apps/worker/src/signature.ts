// Standard Webhooks v1 signatures (https://www.standardwebhooks.com).
//
// The receiver shares the endpoint secret with us and recomputes the HMAC of "id.timestamp.body".
// A match proves the webhook came from us and that none of the three parts was changed:
// - body: a forged or edited payload fails verification.
// - timestamp: the time of this attempt. Receivers reject old timestamps (typically > 5 minutes),
//   so a captured webhook cannot be replayed later. Every retry is signed again with a new one.
// - id: the event id, the same on every retry, so receivers can drop duplicates.
import { createHmac } from "node:crypto";

export type WebhookHeaders = {
  "webhook-id": string;
  "webhook-timestamp": string;
  "webhook-signature": string;
};

const SECRET_PREFIX = "whsec_";

export function signWebhook(input: {
  id: string;
  timestamp: number; // unix seconds
  body: string; // the exact bytes sent; re-serializing the payload would change the signature
  secret: string; // "whsec_" + base64 key
}): WebhookHeaders {
  const encodedKey = input.secret.startsWith(SECRET_PREFIX) ? input.secret.slice(SECRET_PREFIX.length) : input.secret;
  const key = Buffer.from(encodedKey, "base64");
  const signature = createHmac("sha256", key).update(`${input.id}.${input.timestamp}.${input.body}`).digest("base64");
  return {
    "webhook-id": input.id,
    "webhook-timestamp": String(input.timestamp),
    "webhook-signature": `v1,${signature}`,
  };
}
