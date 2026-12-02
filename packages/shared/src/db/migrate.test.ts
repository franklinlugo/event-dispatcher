import { randomUUID } from "node:crypto";
import { mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pg from "pg";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { MIGRATIONS_DIR, runMigrations } from "./migrate.ts";
import { testDatabaseUrl } from "./test-database.ts";

// Each test gets its own empty Postgres schema, so the runner starts from scratch
// without touching the `public` schema that other test files use.
let schema: string;
let clients: pg.Client[] = [];
let tempDirs: string[] = [];

async function connect(): Promise<pg.Client> {
  const client = new pg.Client({ connectionString: testDatabaseUrl() });
  await client.connect();
  await client.query(`SET search_path TO ${schema}`);
  clients.push(client);
  return client;
}

async function migrationsDir(files: Record<string, string>): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "migrations-"));
  tempDirs.push(dir);
  for (const [name, sql] of Object.entries(files)) {
    await writeFile(join(dir, name), sql);
  }
  return dir;
}

async function appliedVersions(client: pg.Client): Promise<string[]> {
  const result = await client.query<{ version: string }>(
    "SELECT version FROM schema_migrations ORDER BY version",
  );
  return result.rows.map((row) => row.version);
}

beforeEach(async () => {
  schema = `migrate_test_${randomUUID().replaceAll("-", "")}`;
  const client = await connect();
  await client.query(`CREATE SCHEMA ${schema}`);
});

afterEach(async () => {
  const [first] = clients;
  await first?.query(`DROP SCHEMA ${schema} CASCADE`);
  await Promise.all(clients.map((client) => client.end()));
  await Promise.all(tempDirs.map((dir) => rm(dir, { recursive: true, force: true })));
  clients = [];
  tempDirs = [];
});

describe("runMigrations", () => {
  it("applies every migration once and does nothing on the second run", async () => {
    const client = await connect();
    const files = (await readdir(MIGRATIONS_DIR)).filter((file) => file.endsWith(".sql")).sort();

    expect(await runMigrations(client, MIGRATIONS_DIR)).toEqual(files);
    expect(await runMigrations(client, MIGRATIONS_DIR)).toEqual([]);
    expect(await appliedVersions(client)).toEqual(files);
  });

  it("rolls back a failing migration completely and keeps earlier ones", async () => {
    const client = await connect();
    const dir = await migrationsDir({
      "0001_ok.sql": "CREATE TABLE ok_table (id int);",
      "0002_broken.sql": "CREATE TABLE broken_table (id int);\nSELECT 1 / 0;",
    });

    await expect(runMigrations(client, dir)).rejects.toThrow("migration 0002_broken.sql failed");

    const tables = await client.query<{ ok: string | null; broken: string | null }>(
      "SELECT to_regclass('ok_table') AS ok, to_regclass('broken_table') AS broken",
    );
    expect(tables.rows[0]).toEqual({ ok: "ok_table", broken: null });
    expect(await appliedVersions(client)).toEqual(["0001_ok.sql"]);
  });

  it("applies each migration exactly once when two runners start at the same time", async () => {
    const [a, b] = [await connect(), await connect()];
    const dir = await migrationsDir({
      "0001_first.sql": "CREATE TABLE first_table (id int);",
      "0002_second.sql": "CREATE TABLE second_table (id int);",
    });

    const results = await Promise.all([runMigrations(a, dir), runMigrations(b, dir)]);

    // One runner applies everything; the other waits for the lock and finds nothing pending.
    expect(results.flat().sort()).toEqual(["0001_first.sql", "0002_second.sql"]);
    expect(await appliedVersions(a)).toEqual(["0001_first.sql", "0002_second.sql"]);
  });
});
