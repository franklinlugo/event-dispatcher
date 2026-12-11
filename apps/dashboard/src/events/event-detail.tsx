import type { Delivery, EventDetail as EventDetailData } from "../api.ts";
import { ErrorAlert } from "../ui/error-alert.tsx";
import { StatusBadge } from "../ui/status-badge.tsx";

export function EventDetail({
  event,
  replayingId,
  replayError,
  onReplay,
}: {
  event: EventDetailData;
  replayingId: string | null;
  replayError: string | null;
  onReplay: (deliveryId: string) => void;
}) {
  return (
    <section className="space-y-6">
      <a href="#/" className="text-sm text-blue-700 hover:underline">
        ← All events
      </a>
      <div>
        <h1 className="text-xl font-semibold">{event.type}</h1>
        <p className="font-mono text-xs text-slate-500">{event.id}</p>
        <p className="text-sm text-slate-500">{new Date(event.createdAt).toLocaleString()}</p>
      </div>
      <pre className="overflow-x-auto rounded-lg bg-slate-900 p-4 text-xs text-slate-100">
        {JSON.stringify(event.payload, null, 2)}
      </pre>
      {replayError && <ErrorAlert message={`Replay failed: ${replayError}`} />}
      <h2 className="text-lg font-semibold">Deliveries</h2>
      {event.deliveries.length === 0 ? (
        <p className="text-sm text-slate-600">No endpoint was subscribed to this event type.</p>
      ) : (
        event.deliveries.map((delivery) => (
          <DeliveryCard
            key={delivery.id}
            delivery={delivery}
            replaying={replayingId === delivery.id}
            onReplay={() => onReplay(delivery.id)}
          />
        ))
      )}
    </section>
  );
}

function DeliveryCard({ delivery, replaying, onReplay }: { delivery: Delivery; replaying: boolean; onReplay: () => void }) {
  return (
    <article aria-label={delivery.url} className="space-y-3 rounded-lg border border-slate-200 bg-white p-4">
      <div className="flex items-center justify-between gap-4">
        <div className="min-w-0">
          <p className="truncate font-mono text-sm">{delivery.url}</p>
          {delivery.replayOf && <p className="text-xs text-slate-500">Replay of {delivery.replayOf}</p>}
        </div>
        <div className="flex items-center gap-3">
          <StatusBadge status={delivery.status} />
          {/* Only dead deliveries: the API refuses the rest (README, decision 20). */}
          {delivery.status === "dead" && (
            <button
              type="button"
              onClick={onReplay}
              disabled={replaying}
              className="rounded bg-slate-900 px-3 py-1 text-xs font-medium text-white hover:bg-slate-700 disabled:opacity-50"
            >
              Replay
            </button>
          )}
        </div>
      </div>
      {delivery.attempts.length === 0 ? (
        <p className="text-sm text-slate-500">No attempts yet.</p>
      ) : (
        <table className="w-full text-left text-sm">
          <thead className="text-xs text-slate-500">
            <tr>
              <th className="py-1 font-medium">#</th>
              <th className="py-1 font-medium">Status</th>
              <th className="py-1 font-medium">Duration</th>
              <th className="py-1 font-medium">Error</th>
              <th className="py-1 font-medium">At</th>
            </tr>
          </thead>
          <tbody>
            {delivery.attempts.map((attempt) => (
              <tr key={attempt.attemptNumber} className="border-t border-slate-100">
                <td className="py-1">{attempt.attemptNumber}</td>
                <td className="py-1">{attempt.statusCode ?? "—"}</td>
                <td className="py-1">{attempt.durationMs} ms</td>
                <td className="py-1 text-red-700">{attempt.error ?? ""}</td>
                <td className="py-1 text-slate-500">{new Date(attempt.attemptedAt).toLocaleTimeString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </article>
  );
}
