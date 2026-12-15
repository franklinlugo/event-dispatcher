// The webhook receiver of the chaos run. It counts every request by its webhook-id (the event id)
// and answers 500 to the first request of about one event in five, so some deliveries go through
// a retry queue while the chaos happens. Every later request for that event gets a 200.
import { createHash } from "node:crypto";
import { createServer, type Server } from "node:http";

export interface Receiver {
  // Requests received per webhook-id, failed ones included.
  received(eventId: string): number;
  close(): Promise<void>;
}

// Deterministic, so the expected number of requests per event is known.
export function failsFirstAttempt(eventId: string): boolean {
  return createHash("sha256").update(eventId).digest().readUInt8(0) % 5 === 0;
}

export async function startReceiver(port: number): Promise<Receiver> {
  const counts = new Map<string, number>();
  const server: Server = createServer((req, res) => {
    req.resume(); // the body is not needed; read it so the connection can be reused
    req.on("end", () => {
      const header = req.headers["webhook-id"];
      const eventId = typeof header === "string" ? header : "";
      const before = counts.get(eventId) ?? 0;
      counts.set(eventId, before + 1);
      res.statusCode = before === 0 && failsFirstAttempt(eventId) ? 500 : 200;
      res.end();
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, resolve);
  });
  return {
    received: (eventId) => counts.get(eventId) ?? 0,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
