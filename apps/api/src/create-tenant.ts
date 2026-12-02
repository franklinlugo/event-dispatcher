// Creates a tenant and prints its API key. The key is shown only once: the database keeps
// just its SHA-256 hash, so a lost key cannot be recovered, only replaced.
// Usage: npm run tenant:create -- "My shop"
import pg from "pg";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { generateApiKey, hashApiKey } from "./api-key.ts";

const name = process.argv[2]?.trim();
if (!name) {
  console.error('Usage: npm run tenant:create -- "Tenant name"');
  process.exit(1);
}

const client = new pg.Client({ connectionString: requiredEnv("DATABASE_URL") });
await client.connect();
try {
  const apiKey = generateApiKey();
  const result = await client.query<{ id: string }>(
    "INSERT INTO tenants (name, api_key_hash) VALUES ($1, $2) RETURNING id",
    [name, hashApiKey(apiKey)],
  );
  console.log(`Tenant created: ${name} (${result.rows[0]?.id})`);
  console.log(`API key (shown only once, store it now): ${apiKey}`);
} finally {
  await client.end();
}
