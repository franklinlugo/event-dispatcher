import type { DeliveryStatus } from "../api.ts";

const STYLES: Record<DeliveryStatus, string> = {
  pending: "bg-slate-100 text-slate-700",
  retrying: "bg-amber-100 text-amber-800",
  succeeded: "bg-emerald-100 text-emerald-800",
  dead: "bg-red-100 text-red-800",
};

export function StatusBadge({ status }: { status: DeliveryStatus }) {
  return <span className={`rounded px-2 py-0.5 text-xs font-medium ${STYLES[status]}`}>{status}</span>;
}
