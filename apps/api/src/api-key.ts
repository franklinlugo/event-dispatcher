import { createHash, randomBytes } from "node:crypto";

// API keys are 32 random bytes, so they cannot be guessed. That is why a fast hash (SHA-256)
// is enough here, unlike passwords, which need a slow hash such as bcrypt. SHA-256 is also
// deterministic, so the API can look a tenant up by the hash of the key it receives.
export function generateApiKey(): string {
  return `ed_${randomBytes(32).toString("base64url")}`;
}

export function hashApiKey(apiKey: string): string {
  return createHash("sha256").update(apiKey).digest("hex");
}

// Shared with each endpoint so the receiver can verify HMAC signatures. Standard Webhooks
// format: "whsec_" + standard base64 (not base64url), which the official verifier libraries expect.
export function generateSigningSecret(): string {
  return `whsec_${randomBytes(24).toString("base64")}`;
}
