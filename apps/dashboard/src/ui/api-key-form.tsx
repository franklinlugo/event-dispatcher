import { useState, type FormEvent } from "react";
import { ErrorAlert } from "./error-alert.tsx";

export function ApiKeyForm({ notice, onSubmit }: { notice: string | null; onSubmit: (apiKey: string) => void }) {
  const [value, setValue] = useState("");

  function submit(event: FormEvent) {
    event.preventDefault();
    const apiKey = value.trim();
    if (apiKey) onSubmit(apiKey);
  }

  return (
    <form onSubmit={submit} className="mx-auto mt-16 max-w-md space-y-4 rounded-lg border border-slate-200 bg-white p-6">
      <h1 className="text-xl font-semibold">Delivery history</h1>
      <p className="text-sm text-slate-600">
        Paste a tenant API key (<code>npm run tenant:create</code> prints one). It is kept for this tab only.
      </p>
      {notice && <ErrorAlert message={notice} />}
      <label className="block text-sm font-medium">
        API key
        <input
          type="password"
          autoComplete="off"
          value={value}
          onChange={(event) => setValue(event.target.value)}
          className="mt-1 block w-full rounded border border-slate-300 px-3 py-2 font-mono text-sm"
        />
      </label>
      <button type="submit" className="w-full rounded bg-slate-900 px-4 py-2 text-sm font-medium text-white hover:bg-slate-700">
        Open dashboard
      </button>
    </form>
  );
}
