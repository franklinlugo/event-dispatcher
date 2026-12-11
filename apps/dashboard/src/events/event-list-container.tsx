import { useInfiniteQuery } from "@tanstack/react-query";
import type { ApiClient } from "../api.ts";
import { ErrorAlert, errorMessage } from "../ui/error-alert.tsx";
import { EventList } from "./event-list.tsx";

// Pages through GET /events with the API's cursor: each page's nextCursor fetches the next one.
export function EventListContainer({ api }: { api: ApiClient }) {
  const query = useInfiniteQuery({
    queryKey: ["events"],
    queryFn: ({ pageParam }) => api.listEvents(pageParam),
    initialPageParam: null as string | null,
    getNextPageParam: (lastPage) => lastPage.nextCursor,
  });

  if (query.isPending) return <p className="text-sm text-slate-500">Loading events…</p>;
  if (query.isError) return <ErrorAlert message={`Could not load events: ${errorMessage(query.error)}`} />;

  return (
    <EventList
      events={query.data.pages.flatMap((page) => page.data)}
      hasMore={query.hasNextPage}
      loadingMore={query.isFetchingNextPage}
      onLoadMore={() => void query.fetchNextPage()}
    />
  );
}
