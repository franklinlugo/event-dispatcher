import type pg from "pg";

// Anything that can run a query: the pool (one statement, autocommit) or a client checked out
// of it (several statements inside one transaction). Query functions accept either.
export type Db = pg.Pool | pg.PoolClient;

// Runs `work` inside one transaction on a dedicated client: COMMIT if it resolves, ROLLBACK if
// it throws. Either every statement in `work` is saved, or none is.
export async function withTransaction<T>(pool: pg.Pool, work: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  // A client whose ROLLBACK failed has a broken connection: destroy it instead of reusing it.
  let destroyClient = false;
  try {
    await client.query("BEGIN");
    const result = await work(client);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    try {
      await client.query("ROLLBACK");
    } catch {
      destroyClient = true;
    }
    throw error;
  } finally {
    client.release(destroyClient);
  }
}
