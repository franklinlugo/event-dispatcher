import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { ApiClient } from "../api.ts";
import { ErrorAlert, errorMessage } from "../ui/error-alert.tsx";
import { EventDetail } from "./event-detail.tsx";

// An event with its deliveries and attempts. A replay is queued, not delivered, so after it the
// event is fetched again to show the new delivery (pending until the worker picks it up).
export function EventDetailContainer({ api, eventId }: { api: ApiClient; eventId: string }) {
  const queryClient = useQueryClient();
  const query = useQuery({ queryKey: ["event", eventId], queryFn: () => api.getEvent(eventId) });
  const replay = useMutation({
    mutationFn: (deliveryId: string) => api.replayDelivery(deliveryId),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ["event", eventId] }),
  });

  if (query.isPending) return <p className="text-sm text-slate-500">Loading event…</p>;
  if (query.isError) return <ErrorAlert message={`Could not load the event: ${errorMessage(query.error)}`} />;

  return (
    <EventDetail
      event={query.data}
      replayingId={replay.isPending ? (replay.variables ?? null) : null}
      replayError={replay.isError ? errorMessage(replay.error) : null}
      onReplay={(deliveryId) => replay.mutate(deliveryId)}
    />
  );
}
