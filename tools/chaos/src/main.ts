// Chaos runner: proves that no accepted event is lost while processes and the broker fail.
//
// It starts the API, one publisher and three workers against an isolated database and RabbitMQ
// vhost (see environment.ts), acting as their process supervisor. Each scenario creates its own
// tenant and endpoint, sends events at a steady rate while it breaks something, waits for the
// system to settle, and checks the invariant:
//
//   every event the API accepted (202) ends with its delivery succeeded or dead, and the receiver
//   got a successful request for it.
//
// Duplicates are allowed (delivery is at-least-once): they are counted and reported, not failed.
//
// Usage: npm run chaos [-- <scenario>...]   (all scenarios when none is given)
import { execFile } from "node:child_process";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import pg from "pg";
import {
  chaosEnvironment,
  dropQueuedMessages,
  killBroker,
  resetDatabase,
  resetVhost,
  startBroker,
  type ChaosEnvironment,
} from "./environment.ts";
import { failsFirstAttempt, startReceiver, type Receiver } from "./receiver.ts";
import { supervise, type Supervised } from "./supervisor.ts";

const REPO_ROOT = resolve(import.meta.dirname, "..", "..", "..");
const API_PORT = 3100;
const RECEIVER_PORT = 4100;
const EVENTS_PER_SCENARIO = 200;
const EVENTS_PER_SECOND = 20; // below the API rate limit of 50 per second
const SETTLE_TIMEOUT_MS = 90_000;
const EVENT_TYPE = "chaos.test";
// The publisher's stale delivery sweep, sped up so a lost message is found within seconds.
const STALE_DELIVERY_GRACE_MS = 5_000;
const STALE_DELIVERY_SWEEP_INTERVAL_MS = 1_000;

interface Processes {
  publisher: Supervised;
  workers: Supervised[];
}

interface Scenario {
  name: string;
  description: string;
  // Runs while the events are sent. `sending` turns false once the last event was sent.
  inject(processes: Processes, env: ChaosEnvironment, sending: () => boolean, note: (text: string) => void): Promise<void>;
}

const SCENARIOS: Scenario[] = [
  {
    name: "workers",
    description: "SIGKILL a random worker every 1.5 s, restarted 0.5 s later",
    async inject({ workers }, _env, sending) {
      while (sending()) {
        await sleep(1500);
        workers[Math.floor(Math.random() * workers.length)]?.kill(500);
      }
    },
  },
  {
    name: "publisher",
    description: "SIGKILL the publisher twice, 3 s down each time",
    async inject({ publisher }) {
      await sleep(2000);
      publisher.kill(3000);
      await sleep(4000);
      publisher.kill(3000);
    },
  },
  {
    name: "broker",
    description: "SIGKILL the RabbitMQ container mid-run, then start it again",
    async inject(_processes, _env, _sending, note) {
      await sleep(3000);
      await killBroker(REPO_ROOT);
      note("broker killed");
      await sleep(3000);
      await startBroker(REPO_ROOT);
      note("broker started again");
    },
  },
  {
    name: "message-loss",
    description: "The broker loses every queued message, twice (queues purged)",
    async inject(_processes, env, _sending, note) {
      for (const delayMs of [4000, 5000]) {
        await sleep(delayMs);
        note(`broker lost ${await dropQueuedMessages(env.rabbitmqUrl)} queued messages`);
      }
    },
  },
];

interface Result {
  scenario: string;
  accepted: number;
  rejected: number;
  unfinished: number; // still pending or retrying when the run gave up waiting
  dead: number;
  missing: number; // accepted, but the receiver never got a successful request
  duplicates: number; // requests beyond the ones needed
  settleSeconds: number | null; // null when it never settled
  notes: string[];
}

function log(text: string): void {
  console.log(`[chaos ${new Date().toISOString().slice(11, 19)}] ${text}`);
}

async function createTenant(env: ChaosEnvironment, name: string): Promise<{ id: string; apiKey: string }> {
  const { stdout } = await promisify(execFile)(process.execPath, [join(REPO_ROOT, "apps/api/src/create-tenant.ts"), name], {
    env: { ...process.env, DATABASE_URL: env.databaseUrl },
  });
  const id = /\(([0-9a-f-]{36})\)/.exec(stdout)?.[1];
  const apiKey = /API key[^:]*: (\S+)/.exec(stdout)?.[1];
  if (!id || !apiKey) throw new Error("could not read the tenant id and API key from create-tenant");
  return { id, apiKey };
}

async function api(apiKey: string, path: string, body: unknown): Promise<Response> {
  return fetch(`http://localhost:${API_PORT}${path}`, {
    method: "POST",
    headers: { authorization: `Bearer ${apiKey}`, "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

async function waitForApi(): Promise<void> {
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    try {
      await fetch(`http://localhost:${API_PORT}/endpoints`); // any answer (401) means it is up
      return;
    } catch {
      await sleep(250);
    }
  }
  throw new Error(`the API did not start on port ${API_PORT}; see its log`);
}

async function sendEvents(apiKey: string): Promise<{ accepted: string[]; rejected: number }> {
  const accepted: string[] = [];
  let rejected = 0;
  for (let index = 0; index < EVENTS_PER_SCENARIO; index++) {
    const startedAt = Date.now();
    try {
      const response = await api(apiKey, "/events", { type: EVENT_TYPE, payload: { index } });
      if (response.status === 202) accepted.push(((await response.json()) as { id: string }).id);
      else rejected += 1;
    } catch {
      rejected += 1;
    }
    await sleep(Math.max(0, 1000 / EVENTS_PER_SECOND - (Date.now() - startedAt)));
  }
  return { accepted, rejected };
}

async function deliveryStatuses(pool: pg.Pool, tenantId: string): Promise<Map<string, string>> {
  const { rows } = await pool.query<{ event_id: string; status: string }>(
    `SELECT d.event_id, d.status
     FROM deliveries d JOIN events e ON e.id = d.event_id
     WHERE e.tenant_id = $1 AND d.replay_of IS NULL`,
    [tenantId],
  );
  return new Map(rows.map((row) => [row.event_id, row.status]));
}

async function runScenario(
  scenario: Scenario,
  env: ChaosEnvironment,
  pool: pg.Pool,
  processes: Processes,
  receiver: Receiver,
): Promise<Result> {
  log(`scenario ${scenario.name}: ${scenario.description}`);
  const notes: string[] = [];
  const note = (text: string) => {
    notes.push(text);
    log(`  ${text}`);
  };
  const tenant = await createTenant(env, `Chaos ${scenario.name}`);
  const endpoint = await api(tenant.apiKey, "/endpoints", {
    url: `http://localhost:${RECEIVER_PORT}/webhooks`,
    eventTypes: [EVENT_TYPE],
  });
  if (endpoint.status !== 201) throw new Error(`creating the endpoint failed with ${endpoint.status}`);

  const supervised = [processes.publisher, ...processes.workers];
  const killsBefore = supervised.map((p) => p.kills());
  let sending = true;
  const [{ accepted, rejected }] = await Promise.all([
    sendEvents(tenant.apiKey).finally(() => {
      sending = false;
    }),
    scenario.inject(processes, env, () => sending, note),
  ]);
  log(`  sent ${accepted.length + rejected} events, ${accepted.length} accepted; waiting for the system to settle`);

  const sentAt = Date.now();
  let statuses = await deliveryStatuses(pool, tenant.id);
  const unfinished = () => accepted.filter((id) => ["pending", "retrying"].includes(statuses.get(id) ?? "pending"));
  while (unfinished().length > 0 && Date.now() - sentAt < SETTLE_TIMEOUT_MS) {
    await sleep(1000);
    statuses = await deliveryStatuses(pool, tenant.id);
  }
  const stuck = unfinished().length;

  let missing = 0;
  let duplicates = 0;
  for (const id of accepted) {
    const needed = failsFirstAttempt(id) ? 2 : 1;
    const received = receiver.received(id);
    if (received < needed) missing += 1;
    duplicates += Math.max(0, received - needed);
  }
  const kills = supervised
    .map((p, index) => ({ name: p.name, count: p.kills() - (killsBefore[index] ?? 0) }))
    .filter((k) => k.count > 0);
  if (kills.length > 0) note(`SIGKILLs: ${kills.map((k) => `${k.name} ${k.count}`).join(", ")}`);
  return {
    scenario: scenario.name,
    accepted: accepted.length,
    rejected,
    unfinished: stuck,
    dead: accepted.filter((id) => statuses.get(id) === "dead").length,
    missing,
    duplicates,
    settleSeconds: stuck === 0 ? Math.round((Date.now() - sentAt) / 1000) : null,
    notes,
  };
}

function passed(result: Result): boolean {
  return result.unfinished === 0 && result.missing === 0;
}

function report(results: Result[]): void {
  console.log("");
  console.log("scenario       accepted  rejected  unfinished  missing  dead  duplicates  settled   result");
  for (const r of results) {
    console.log(
      [
        r.scenario.padEnd(13),
        String(r.accepted).padStart(9),
        String(r.rejected).padStart(9),
        String(r.unfinished).padStart(11),
        String(r.missing).padStart(8),
        String(r.dead).padStart(5),
        String(r.duplicates).padStart(11),
        (r.settleSeconds === null ? "never" : `${r.settleSeconds} s`).padStart(8),
        passed(r) ? "  PASS" : "  FAIL",
      ].join(" "),
    );
  }
  console.log("");
}

async function main(): Promise<void> {
  const requested = process.argv.slice(2);
  const unknown = requested.filter((name) => !SCENARIOS.some((s) => s.name === name));
  if (unknown.length > 0) {
    throw new Error(`unknown scenario ${unknown.join(", ")}; choose from ${SCENARIOS.map((s) => s.name).join(", ")}`);
  }
  const scenarios = requested.length === 0 ? SCENARIOS : SCENARIOS.filter((s) => requested.includes(s.name));

  const env = chaosEnvironment();
  log("resetting the chaos database and RabbitMQ vhost");
  await resetDatabase(env.databaseUrl);
  await resetVhost(REPO_ROOT, env.rabbitmqUrl);
  const logDir = await mkdtemp(join(tmpdir(), "event-dispatcher-chaos-"));
  log(`process logs in ${logDir}`);

  const shared = {
    DATABASE_URL: env.databaseUrl,
    RABBITMQ_URL: env.rabbitmqUrl,
    KAFKA_BROKERS: env.kafkaBrokers,
    LOG_LEVEL: "info",
  };
  const app = (name: string, script: string, extra: Record<string, string>) =>
    supervise({ name, script: join(REPO_ROOT, script), env: { ...shared, ...extra }, logFile: join(logDir, `${name}.log`) });

  const receiver = await startReceiver(RECEIVER_PORT);
  const apiProcess = app("api", "apps/api/src/server.ts", {
    API_PORT: String(API_PORT),
    API_METRICS_PORT: "9211",
    RATE_LIMITER: "postgres",
  });
  const processes: Processes = {
    publisher: app("publisher", "apps/publisher/src/main.ts", {
      PUBLISHER_METRICS_PORT: "9212",
      STALE_DELIVERY_GRACE_MS: String(STALE_DELIVERY_GRACE_MS),
      STALE_DELIVERY_SWEEP_INTERVAL_MS: String(STALE_DELIVERY_SWEEP_INTERVAL_MS),
    }),
    workers: [1, 2, 3].map((n) => app(`worker-${n}`, "apps/worker/src/main.ts", { WORKER_METRICS_PORT: String(9212 + n) })),
  };
  const all = [apiProcess, processes.publisher, ...processes.workers];
  const stopAll = async () => {
    await Promise.all(all.map((p) => p.stop()));
    await receiver.close();
  };
  process.once("SIGINT", () => {
    void stopAll().finally(() => process.exit(130));
  });

  const pool = new pg.Pool({ connectionString: env.databaseUrl });
  const results: Result[] = [];
  try {
    await waitForApi();
    for (const scenario of scenarios) {
      results.push(await runScenario(scenario, env, pool, processes, receiver));
    }
  } finally {
    await stopAll();
    await pool.end();
  }
  report(results);
  for (const r of results.filter((result) => result.notes.length > 0)) log(`${r.scenario}: ${r.notes.join("; ")}`);
  process.exitCode = results.every(passed) ? 0 : 1;
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exit(1);
});
