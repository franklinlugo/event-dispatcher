import type { EventSummary } from "../api.ts";
import { eventHref } from "../use-hash-route.ts";

export function EventList({
  events,
  hasMore,
  loadingMore,
  onLoadMore,
}: {
  events: EventSummary[];
  hasMore: boolean;
  loadingMore: boolean;
  onLoadMore: () => void;
}) {
  if (events.length === 0) {
    return <p className="text-sm text-slate-600">No events yet. Publish one with POST /events.</p>;
  }
  return (
    <section className="space-y-4">
      <h1 className="text-xl font-semibold">Events</h1>
      <ul className="divide-y divide-slate-200 rounded-lg border border-slate-200 bg-white">
        {events.map((event) => (
          <li key={event.id} className="flex items-center justify-between gap-4 px-4 py-3 text-sm">
            <span className="font-medium">{event.type}</span>
            <a href={eventHref(event.id)} className="font-mono text-xs text-blue-700 hover:underline">
              {event.id}
            </a>
            <time dateTime={event.createdAt} className="text-slate-500">
              {new Date(event.createdAt).toLocaleString()}
            </time>
          </li>
        ))}
      </ul>
      {hasMore && (
        <button
          type="button"
          onClick={onLoadMore}
          disabled={loadingMore}
          className="rounded border border-slate-300 bg-white px-4 py-2 text-sm hover:bg-slate-100 disabled:opacity-50"
        >
          Load more
        </button>
      )}
    </section>
  );
}
