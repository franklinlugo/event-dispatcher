// Minimal forward-only migration runner.
// Applies every packages/shared/migrations/*.sql file not yet recorded in schema_migrations,
// in filename order. Each file runs in its own transaction together with its bookkeeping row,
// so a failing migration leaves no partial changes behind.
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import pg from "pg";

const MIGRATIONS_DIR = join(import.meta.dirname, "..", "..", "migrations");
// Arbitrary constant shared by every runner, so only one can migrate at a time.
const MIGRATION_LOCK_ID = 727_001;

async function migrate(): Promise<void> {
  const connectionString = process.env["DATABASE_URL"];
  if (!connectionString) {
    throw new Error("DATABASE_URL is not set");
  }

  const client = new pg.Client({ connectionString });
  await client.connect();

  try {
    // Two deploys starting at once must not apply the same migration twice.
    await client.query("SELECT pg_advisory_lock($1)", [MIGRATION_LOCK_ID]);

    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version     text PRIMARY KEY,
        applied_at  timestamptz NOT NULL DEFAULT now()
      )
    `);

    const applied = await client.query<{ version: string }>("SELECT version FROM schema_migrations");
    const appliedVersions = new Set(applied.rows.map((row) => row.version));

    const files = (await readdir(MIGRATIONS_DIR)).filter((file) => file.endsWith(".sql")).sort();
    const pending = files.filter((file) => !appliedVersions.has(file));

    if (pending.length === 0) {
      console.log(JSON.stringify({ level: "info", msg: "no pending migrations" }));
      return;
    }

    for (const file of pending) {
      const sql = await readFile(join(MIGRATIONS_DIR, file), "utf8");
      try {
        await client.query("BEGIN");
        await client.query(sql);
        await client.query("INSERT INTO schema_migrations (version) VALUES ($1)", [file]);
        await client.query("COMMIT");
        console.log(JSON.stringify({ level: "info", msg: "migration applied", version: file }));
      } catch (error) {
        await client.query("ROLLBACK");
        throw new Error(`migration ${file} failed`, { cause: error });
      }
    }
  } finally {
    await client.query("SELECT pg_advisory_unlock($1)", [MIGRATION_LOCK_ID]).catch(() => undefined);
    await client.end();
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

migrate().catch((error: unknown) => {
  console.error(JSON.stringify({ level: "error", msg: "migration failed", error: describe(error) }));
  process.exit(1);
});
