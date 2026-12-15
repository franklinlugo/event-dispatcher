// Isolated infrastructure for a chaos run, so it never touches development data:
// - Postgres: the `<dev database>_chaos` database, wiped and migrated on every run.
// - RabbitMQ: the `chaos` vhost, deleted and created again on every run. A vhost has its own
//   exchanges and queues, so a dev worker never sees chaos messages and the other way around.
// Kafka is shared: the chaos publisher relays its delivery results to the same topic as dev.
//
// The broker itself is shared by every vhost, so killing it (one of the scenarios) also stops the
// dev vhost for a few seconds.
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import amqp from "amqplib";
import pg from "pg";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { MIGRATIONS_DIR, runMigrations } from "@event-dispatcher/shared/db/migrate";
import { DELIVERIES_TOPOLOGY } from "@event-dispatcher/shared/topology";

const run = promisify(execFile);

export const VHOST = "chaos";

export interface ChaosEnvironment {
  databaseUrl: string;
  rabbitmqUrl: string;
  kafkaBrokers: string;
}

export function chaosEnvironment(): ChaosEnvironment {
  const database = new URL(requiredEnv("DATABASE_URL"));
  database.pathname = `${database.pathname}_chaos`;
  const broker = new URL(requiredEnv("RABBITMQ_URL"));
  broker.pathname = `/${VHOST}`;
  return { databaseUrl: database.toString(), rabbitmqUrl: broker.toString(), kafkaBrokers: requiredEnv("KAFKA_BROKERS") };
}

// docker compose finds compose.yaml from the repository root.
async function compose(repoRoot: string, ...args: string[]): Promise<string> {
  const { stdout } = await run("docker", ["compose", ...args], { cwd: repoRoot });
  return stdout;
}

export async function resetDatabase(databaseUrl: string): Promise<void> {
  const url = new URL(databaseUrl);
  const name = url.pathname.slice(1);
  // The schema is dropped below, so refuse anything that is not a chaos database.
  if (!/^[a-z0-9_]+_chaos$/.test(name)) throw new Error(`Refusing to reset "${name}": it must end in _chaos`);

  const adminUrl = new URL(url);
  adminUrl.pathname = "/postgres";
  const admin = new pg.Client({ connectionString: adminUrl.toString() });
  await admin.connect();
  try {
    const exists = await admin.query("SELECT 1 FROM pg_database WHERE datname = $1", [name]);
    // Identifiers cannot be query parameters; the name was validated above.
    if (exists.rowCount === 0) await admin.query(`CREATE DATABASE "${name}"`);
  } finally {
    await admin.end();
  }

  const client = new pg.Client({ connectionString: databaseUrl });
  await client.connect();
  try {
    await client.query("DROP SCHEMA public CASCADE");
    await client.query("CREATE SCHEMA public");
    await runMigrations(client, MIGRATIONS_DIR);
  } finally {
    await client.end();
  }
}

export async function resetVhost(repoRoot: string, rabbitmqUrl: string): Promise<void> {
  const user = decodeURIComponent(new URL(rabbitmqUrl).username);
  await compose(repoRoot, "exec", "-T", "rabbitmq", "rabbitmqctl", "delete_vhost", VHOST).catch(() => "");
  await compose(repoRoot, "exec", "-T", "rabbitmq", "rabbitmqctl", "add_vhost", VHOST);
  await compose(repoRoot, "exec", "-T", "rabbitmq", "rabbitmqctl", "set_permissions", "-p", VHOST, user, ".*", ".*", ".*");
}

// SIGKILL to the broker container: no clean shutdown, like a crashed node.
export async function killBroker(repoRoot: string): Promise<void> {
  await compose(repoRoot, "kill", "rabbitmq");
}

export async function startBroker(repoRoot: string): Promise<void> {
  await compose(repoRoot, "up", "-d", "--wait", "rabbitmq");
}

// Simulates a broker that loses messages it had already confirmed: a disk that did not keep
// them, a node lost with its unreplicated queue. Purging drops every ready message of the
// delivery queues and wait queues. Messages a worker holds unacked are not touched.
export async function dropQueuedMessages(rabbitmqUrl: string): Promise<number> {
  const connection = await amqp.connect(rabbitmqUrl);
  try {
    const channel = await connection.createChannel();
    const queues = [...DELIVERIES_TOPOLOGY.shards, ...DELIVERIES_TOPOLOGY.retries.map((tier) => tier.queue)];
    let dropped = 0;
    for (const queue of queues) dropped += (await channel.purgeQueue(queue)).messageCount;
    return dropped;
  } finally {
    await connection.close();
  }
}
