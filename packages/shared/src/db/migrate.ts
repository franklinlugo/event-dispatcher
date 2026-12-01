// Minimal forward-only migration runner.
// Applies every .sql file in the migrations directory that is not yet recorded in
// schema_migrations, in filename order. Each file runs in its own transaction together with
// its bookkeeping row, so a failing migration leaves no partial changes behind.
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";

export const MIGRATIONS_DIR = join(import.meta.dirname, "..", "..", "migrations");
// Arbitrary constant shared by every runner, so only one can migrate at a time.
const MIGRATION_LOCK_ID = 727_001;

/** Applies pending migrations from `dir` and returns the versions applied by this call. */
export async function runMigrations(client: pg.Client, dir: string): Promise<string[]> {
  // Two deploys starting at once must not apply the same migration twice.
  await client.query("SELECT pg_advisory_lock($1)", [MIGRATION_LOCK_ID]);
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version     text PRIMARY KEY,
        applied_at  timestamptz NOT NULL DEFAULT now()
      )
    `);

    const applied = await client.query<{ version: string }>("SELECT version FROM schema_migrations");
    const appliedVersions = new Set(applied.rows.map((row) => row.version));

    const files = (await readdir(dir)).filter((file) => file.endsWith(".sql")).sort();
    const pending = files.filter((file) => !appliedVersions.has(file));

    for (const file of pending) {
      const sql = await readFile(join(dir, file), "utf8");
      try {
        await client.query("BEGIN");
        await client.query(sql);
        await client.query("INSERT INTO schema_migrations (version) VALUES ($1)", [file]);
        await client.query("COMMIT");
      } catch (error) {
        await client.query("ROLLBACK");
        throw new Error(`migration ${file} failed`, { cause: error });
      }
    }
    return pending;
  } finally {
    // If the connection is already broken, Postgres releases the lock when it closes.
    await client.query("SELECT pg_advisory_unlock($1)", [MIGRATION_LOCK_ID]).catch(() => undefined);
  }
}

// Connection failures surface as an AggregateError with an empty message, so the code
// (e.g. ECONNREFUSED) is what tells you the database is not reachable.
function describe(error: unknown): string {
  if (!(error instanceof Error)) return String(error);
  const code = "code" in error ? ` (${String(error.code)})` : "";
  const cause = error.cause === undefined ? "" : `: ${describe(error.cause)}`;
  return `${error.message || error.name}${code}${cause}`;
}

async function main(): Promise<void> {
  const connectionString = process.env["DATABASE_URL"];
  if (!connectionString) {
    throw new Error("DATABASE_URL is not set");
  }

  const client = new pg.Client({ connectionString });
  await client.connect();
  try {
    const applied = await runMigrations(client, MIGRATIONS_DIR);
    if (applied.length === 0) {
      console.log(JSON.stringify({ level: "info", msg: "no pending migrations" }));
    }
    for (const version of applied) {
      console.log(JSON.stringify({ level: "info", msg: "migration applied", version }));
    }
  } finally {
    await client.end();
  }
}

// Run only when executed as a script (`npm run migrate`), not when imported by tests.
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((error: unknown) => {
    console.error(JSON.stringify({ level: "error", msg: "migration failed", error: describe(error) }));
    process.exit(1);
  });
}
