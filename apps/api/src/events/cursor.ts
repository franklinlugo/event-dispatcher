// Opaque cursor for keyset pagination of events: the (created_at, id) of the last event on a page.
// The next page is every event strictly before it in (created_at DESC, id DESC) order, so events
// created while a client pages never shift or repeat rows.
//
// created_at travels as Postgres text with microseconds, never through a JavaScript Date: a Date
// keeps only milliseconds, and events inside the same millisecond would repeat or go missing.
import { z } from "zod";

export interface EventCursor {
  createdAt: string; // e.g. 2026-12-10T12:00:00.123456Z
  id: string;
}

const cursorTuple = z.tuple([z.string().regex(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/), z.uuid()]);

export function encodeCursor(cursor: EventCursor): string {
  return Buffer.from(JSON.stringify([cursor.createdAt, cursor.id])).toString("base64url");
}

// Returns null for anything that is not a cursor this API produced.
export function decodeCursor(value: string): EventCursor | null {
  let decoded: unknown;
  try {
    decoded = JSON.parse(Buffer.from(value, "base64url").toString("utf8"));
  } catch {
    return null;
  }
  const parsed = cursorTuple.safeParse(decoded);
  return parsed.success ? { createdAt: parsed.data[0], id: parsed.data[1] } : null;
}
