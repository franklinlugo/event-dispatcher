// One HTTP attempt against a receiver we do not control. It never throws: every outcome
// (response, timeout, network error) becomes an AttemptResult that gets recorded.
//
// - Timeout: an endpoint that never answers would otherwise block this worker forever.
// - No redirects: a 3xx counts as a failure. Following it would let an endpoint send us to any
//   URL, including internal services.
// - Only the status code matters: the response body is discarded unread, so a receiver that
//   answers with a huge body cannot exhaust our memory.
export interface AttemptResult {
  succeeded: boolean;
  statusCode: number | null; // null when no response arrived
  durationMs: number;
  error: string | null;
}

export async function sendWebhook(
  url: string,
  body: string,
  headers: Record<string, string>,
  timeoutMs: number,
): Promise<AttemptResult> {
  const startedAt = performance.now();
  const elapsed = () => Math.round(performance.now() - startedAt);
  try {
    const response = await fetch(url, {
      method: "POST",
      headers: { ...headers, "content-type": "application/json", "user-agent": "event-dispatcher" },
      body,
      redirect: "manual",
      signal: AbortSignal.timeout(timeoutMs),
    });
    await response.body?.cancel().catch(() => {});
    const succeeded = response.status >= 200 && response.status < 300;
    return { succeeded, statusCode: response.status, durationMs: elapsed(), error: null };
  } catch (error) {
    return { succeeded: false, statusCode: null, durationMs: elapsed(), error: describeError(error, timeoutMs) };
  }
}

function describeError(error: unknown, timeoutMs: number): string {
  if (error instanceof Error && error.name === "TimeoutError") return `timeout after ${timeoutMs}ms`;
  // fetch reports network failures as TypeError("fetch failed") with the real reason in `cause`.
  if (error instanceof Error && error.cause instanceof Error) return describeCause(error.cause);
  return error instanceof Error ? error.message : String(error);
}

// A host with several addresses (localhost: ::1 and 127.0.0.1) is tried on each; when all fail,
// the cause is an AggregateError with an empty message and one error per address inside.
function describeCause(cause: Error): string {
  if (cause instanceof AggregateError && cause.errors.length > 0) {
    return cause.errors.map((inner) => (inner instanceof Error ? inner.message : String(inner))).join("; ");
  }
  return cause.message;
}
