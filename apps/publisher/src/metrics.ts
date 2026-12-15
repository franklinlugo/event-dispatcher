// Outbox backlog metrics, read from Postgres on every scrape.
//
// - outbox_pending_rows{table}: rows written but not yet published.
// - outbox_oldest_pending_age_seconds{table}: how long the oldest of them has waited.
// - stale_deliveries_requeued_total: deliveries the stale delivery sweep republished.
//
// A growing age is the alarm for a publisher that runs but cannot publish: its loop is stuck or
// its broker is down (Kafka for result_outbox; a lost RabbitMQ connection makes the publisher
// exit). The row count alone can be high during a healthy burst. A publisher that is down reports
// nothing, so that case shows as up{job="publisher"} == 0, not here.
//
// If Postgres cannot be read, the backlog series are left out of that scrape and a warning is
// logged; the rest of the page is still served. A guessed value would hide the outage, and
// failing the whole page would make the publisher look down.
import type pg from "pg";
import { Counter, Gauge, type Registry } from "prom-client";
import type { Logger } from "@event-dispatcher/shared/logger";

interface BacklogRow {
  table: "outbox" | "result_outbox";
  pending: number;
  oldest_age_seconds: number;
}

// Both tables have a partial index on their pending rows, so this scans only the backlog.
const BACKLOG_SQL = `
  SELECT 'outbox' AS table, count(*)::int AS pending,
         coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS oldest_age_seconds
  FROM outbox WHERE published_at IS NULL
  UNION ALL
  SELECT 'result_outbox', count(*)::int,
         coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
  FROM result_outbox WHERE published_at IS NULL`;

export function outboxMetrics(registry: Registry, pool: pg.Pool, logger: Logger): void {
  // Each gauge reads the backlog in its own collect: the registry collects metrics concurrently,
  // so sharing one query between them would need coordination for a saving of one small query.
  const backlogGauge = (name: string, help: string, value: (row: BacklogRow) => number) =>
    new Gauge({
      name,
      help,
      labelNames: ["table"],
      registers: [registry],
      async collect() {
        this.reset();
        try {
          const { rows } = await pool.query<BacklogRow>(BACKLOG_SQL);
          for (const row of rows) this.set({ table: row.table }, value(row));
        } catch (error) {
          logger.warn("reading the outbox backlog for metrics failed", {
            error: error instanceof Error ? error.message : String(error),
          });
        }
      },
    });

  backlogGauge("outbox_pending_rows", "Outbox rows not yet published, by table.", (row) => row.pending);
  backlogGauge(
    "outbox_oldest_pending_age_seconds",
    "Age of the oldest unpublished outbox row, by table; 0 when none is pending.",
    (row) => row.oldest_age_seconds,
  );
}

// Any increase means a delivery message was lost, or waited far longer than its retry schedule
// allows: worth an alert even though the sweep already repaired it. No labels, so it starts at 0.
export function staleDeliveryCounter(registry: Registry): Counter {
  return new Counter({
    name: "stale_deliveries_requeued_total",
    help: "Deliveries the stale delivery sweep republished because their message never came back.",
    registers: [registry],
  });
}
