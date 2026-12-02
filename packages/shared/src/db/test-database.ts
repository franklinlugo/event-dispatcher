// Test database helpers and the Vitest global setup.
// Integration tests use a separate database (`<dev database>_test`) so they never touch dev data.
import pg from "pg";
import { MIGRATIONS_DIR, runMigrations } from "./migrate.ts";

export function testDatabaseUrl(): string {
  const explicit = process.env["TEST_DATABASE_URL"];
  if (explicit) return explicit;

  const base = process.env["DATABASE_URL"];
  if (!base) {
    throw new Error("Set TEST_DATABASE_URL or DATABASE_URL to run integration tests");
  }
  const url = new URL(base);
  url.pathname = `${url.pathname}_test`;
  return url.toString();
}

// Runs once before all test files: create the database if missing, wipe it, apply migrations.
export async function setup(): Promise<void> {
  const url = new URL(testDatabaseUrl());
  const databaseName = url.pathname.slice(1);

  // The schema is dropped below, so refuse anything that does not look like a test database.
  if (!/^[a-z0-9_]+_test$/.test(databaseName)) {
    throw new Error(`Refusing to reset "${databaseName}": test database names must end in _test`);
  }

  const adminUrl = new URL(url);
  adminUrl.pathname = "/postgres";
  const admin = new pg.Client({ connectionString: adminUrl.toString() });
  await admin.connect();
  try {
    const exists = await admin.query("SELECT 1 FROM pg_database WHERE datname = $1", [databaseName]);
    if (exists.rowCount === 0) {
      // Identifiers cannot be query parameters; the name was validated above.
      await admin.query(`CREATE DATABASE "${databaseName}"`);
    }
  } finally {
    await admin.end();
  }

  const client = new pg.Client({ connectionString: url.toString() });
  await client.connect();
  try {
    await client.query("DROP SCHEMA public CASCADE");
    await client.query("CREATE SCHEMA public");
    await runMigrations(client, MIGRATIONS_DIR);
  } finally {
    await client.end();
  }
}
