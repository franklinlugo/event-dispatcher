import { describe, expect, it } from "vitest";
import { generateSigningSecret } from "./api-key.ts";

describe("generateSigningSecret", () => {
  // Many samples: a base64url secret only differs from base64 when it happens to contain "-" or "_".
  it("uses the Standard Webhooks format: whsec_ plus standard base64 of 24 random bytes", () => {
    const secrets = Array.from({ length: 200 }, () => generateSigningSecret());

    for (const secret of secrets) {
      expect(secret).toMatch(/^whsec_[A-Za-z0-9+/]{32}$/);
      expect(Buffer.from(secret.slice("whsec_".length), "base64")).toHaveLength(24);
    }
    expect(new Set(secrets).size).toBe(secrets.length);
  });
});
