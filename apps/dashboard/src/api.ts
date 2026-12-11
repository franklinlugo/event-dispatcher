// Typed client for the event-dispatcher API. Requests go to /api on the dashboard's own origin;
// the Vite dev server (or the production reverse proxy) forwards them to the API.

export interface EventSummary {
  id: string;
  type: string;
  createdAt: string;
}

export interface EventPage {
  data: EventSummary[];
  nextCursor: string | null;
}

export interface Attempt {
  attemptNumber: number;
  statusCode: number | null;
  durationMs: number;
  error: string | null;
  attemptedAt: string;
}

export type DeliveryStatus = "pending" | "retrying" | "succeeded" | "dead";

export interface Delivery {
  id: string;
  endpointId: string;
  url: string;
  replayOf: string | null;
  status: DeliveryStatus;
  attemptCount: number;
  lastAttemptAt: string | null;
  attempts: Attempt[];
}

export interface EventDetail {
  id: string;
  type: string;
  payload: Record<string, unknown>;
  createdAt: string;
  deliveries: Delivery[];
}

export const PAGE_SIZE = 20;

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, code: string) {
    super(code);
    this.name = "ApiError";
    this.status = status;
  }
}

export function isUnauthorized(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401;
}

export interface ApiClient {
  listEvents(cursor: string | null): Promise<EventPage>;
  getEvent(id: string): Promise<EventDetail>;
  replayDelivery(id: string): Promise<Delivery>;
}

export function createApiClient(apiKey: string, fetchFn: typeof fetch): ApiClient {
  async function request<T>(path: string, method = "GET"): Promise<T> {
    const response = await fetchFn(`/api${path}`, { method, headers: { authorization: `Bearer ${apiKey}` } });
    const body: unknown = await response.json().catch(() => null);
    if (!response.ok) {
      const code =
        typeof body === "object" && body !== null && "error" in body && typeof body.error === "string"
          ? body.error
          : `HTTP ${response.status}`;
      throw new ApiError(response.status, code);
    }
    return body as T;
  }

  return {
    listEvents: (cursor) => {
      const query = new URLSearchParams({ limit: String(PAGE_SIZE) });
      if (cursor) query.set("cursor", cursor);
      return request<EventPage>(`/events?${query.toString()}`);
    },
    getEvent: (id) => request<EventDetail>(`/events/${encodeURIComponent(id)}`),
    replayDelivery: (id) => request<Delivery>(`/deliveries/${encodeURIComponent(id)}/replay`, "POST"),
  };
}
