// SQL for the endpoints feature. Every function takes the connection as a parameter, so a
// caller can run several of them inside one transaction (a pool client after BEGIN).
// Every query filters by tenant_id: a tenant can only ever see its own rows.
import type pg from "pg";

export type Db = pg.Pool | pg.PoolClient;

export interface Endpoint {
  id: string;
  url: string;
  eventTypes: string[];
  isActive: boolean;
  createdAt: Date;
}

interface EndpointRow {
  id: string;
  url: string;
  event_types: string[];
  is_active: boolean;
  created_at: Date;
}

const COLUMNS = "id, url, event_types, is_active, created_at";

function toEndpoint(row: EndpointRow): Endpoint {
  return {
    id: row.id,
    url: row.url,
    eventTypes: row.event_types,
    isActive: row.is_active,
    createdAt: row.created_at,
  };
}

export async function insertEndpoint(
  db: Db,
  input: { tenantId: string; url: string; eventTypes: string[]; secret: string },
): Promise<Endpoint> {
  const result = await db.query<EndpointRow>(
    `INSERT INTO endpoints (tenant_id, url, event_types, secret)
     VALUES ($1, $2, $3, $4)
     RETURNING ${COLUMNS}`,
    [input.tenantId, input.url, input.eventTypes, input.secret],
  );
  const row = result.rows[0];
  if (!row) throw new Error("INSERT ... RETURNING returned no row");
  return toEndpoint(row);
}

export async function findEndpoint(db: Db, tenantId: string, id: string): Promise<Endpoint | undefined> {
  const result = await db.query<EndpointRow>(`SELECT ${COLUMNS} FROM endpoints WHERE tenant_id = $1 AND id = $2`, [
    tenantId,
    id,
  ]);
  const row = result.rows[0];
  return row ? toEndpoint(row) : undefined;
}

export async function listEndpoints(db: Db, tenantId: string): Promise<Endpoint[]> {
  const result = await db.query<EndpointRow>(
    `SELECT ${COLUMNS} FROM endpoints WHERE tenant_id = $1 ORDER BY created_at, id`,
    [tenantId],
  );
  return result.rows.map(toEndpoint);
}
