// Shared setup for worker tests: a real Postgres seed and a real HTTP server acting as the
// webhook receiver.
import { randomUUID } from "node:crypto";
import http from "node:http";
import type { AddressInfo } from "node:net";
import type pg from "pg";

// A Standard Webhooks secret (base64 after the prefix), as the API generates them.
export const TEST_SIGNING_SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";

export interface SeededDelivery {
  deliveryId: string;
  eventId: string;
  tenantId: string;
  endpointId: string;
}

// Inserts a tenant, an endpoint pointing at `url`, an event, and one pending delivery.
export async function seedDelivery(pool: pg.Pool, url: string): Promise<SeededDelivery> {
  const tenant = await pool.query<{ id: string }>(
    "INSERT INTO tenants (name, api_key_hash) VALUES ('shop', $1) RETURNING id",
    [randomUUID()],
  );
  const tenantId = tenant.rows[0]!.id; // INSERT ... RETURNING always returns the row
  const endpoint = await pool.query<{ id: string }>(
    "INSERT INTO endpoints (tenant_id, url, secret, event_types) VALUES ($1, $2, $3, '{order.paid}') RETURNING id",
    [tenantId, url, TEST_SIGNING_SECRET],
  );
  return addDelivery(pool, { tenantId, endpointId: endpoint.rows[0]!.id });
}

// Inserts another event and its pending delivery for an existing endpoint.
export async function addDelivery(
  pool: pg.Pool,
  target: { tenantId: string; endpointId: string },
): Promise<SeededDelivery> {
  const event = await pool.query<{ id: string }>(
    `INSERT INTO events (tenant_id, type, payload) VALUES ($1, 'order.paid', '{"orderId": 42}') RETURNING id`,
    [target.tenantId],
  );
  const eventId = event.rows[0]!.id; // INSERT ... RETURNING always returns the row
  const delivery = await pool.query<{ id: string }>(
    "INSERT INTO deliveries (event_id, endpoint_id) VALUES ($1, $2) RETURNING id",
    [eventId, target.endpointId],
  );
  return { deliveryId: delivery.rows[0]!.id, eventId, tenantId: target.tenantId, endpointId: target.endpointId };
}

// Inserts another endpoint for an existing tenant.
export async function addEndpoint(pool: pg.Pool, tenantId: string, url: string): Promise<string> {
  const endpoint = await pool.query<{ id: string }>(
    "INSERT INTO endpoints (tenant_id, url, secret, event_types) VALUES ($1, $2, $3, '{order.paid}') RETURNING id",
    [tenantId, url, TEST_SIGNING_SECRET],
  );
  return endpoint.rows[0]!.id;
}

export async function resetDatabase(pool: pg.Pool): Promise<void> {
  await pool.query("TRUNCATE delivery_attempts, deliveries, events, endpoints, tenants, outbox, result_outbox RESTART IDENTITY CASCADE");
}

export interface ReceivedRequest {
  method: string;
  path: string;
  headers: http.IncomingHttpHeaders;
  body: string;
}

export interface Receiver {
  url: string;
  requests: ReceivedRequest[];
  close(): Promise<void>;
}

// A webhook receiver on a random port. `respond` decides the response; leaving `res` unanswered
// simulates an endpoint that hangs.
export async function startReceiver(
  respond: (req: http.IncomingMessage, res: http.ServerResponse) => void = (_req, res) => res.writeHead(200).end(),
): Promise<Receiver> {
  const requests: ReceivedRequest[] = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (chunk: Buffer) => (body += chunk.toString()));
    req.on("end", () => {
      requests.push({ method: req.method ?? "", path: req.url ?? "", headers: req.headers, body });
      respond(req, res);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}/webhooks`,
    requests,
    close: () =>
      new Promise((resolve) => {
        server.closeAllConnections(); // drop hanging requests so close() does not wait for them
        server.close(() => resolve());
      }),
  };
}

// A URL on which nothing listens, so the connection is refused.
export async function unusedUrl(): Promise<string> {
  const receiver = await startReceiver();
  await receiver.close();
  return receiver.url;
}

export interface RecordedLog {
  level: string;
  msg: string;
  context: Record<string, unknown>;
}

// A logger that keeps entries in memory so tests can assert on them.
export function recordingLogger() {
  const entries: RecordedLog[] = [];
  const write = (level: string) => (msg: string, context: Record<string, unknown> = {}) => {
    entries.push({ level, msg, context });
  };
  return { entries, logger: { debug: write("debug"), info: write("info"), warn: write("warn"), error: write("error") } };
}
