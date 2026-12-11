// Root container: owns the API key, the route, and what happens when the API rejects the key.
//
// The key lives in sessionStorage: it survives a reload, is gone when the tab closes, and is not
// shared with other tabs. Any script running on this page (an XSS) could read it; a production
// dashboard would sign users in with a session cookie and never hold the API key (README, 21).
import { QueryClientProvider, type QueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useState } from "react";
import { createApiClient, isUnauthorized } from "./api.ts";
import { EventDetailContainer } from "./events/event-detail-container.tsx";
import { EventListContainer } from "./events/event-list-container.tsx";
import { ApiKeyForm } from "./ui/api-key-form.tsx";
import { useHashRoute } from "./use-hash-route.ts";

const API_KEY_STORAGE = "apiKey";
const REJECTED_NOTICE = "The API key was rejected. Paste a valid key for this tenant.";

export function App({ fetchFn, queryClient }: { fetchFn: typeof fetch; queryClient: QueryClient }) {
  const [apiKey, setApiKey] = useState(() => sessionStorage.getItem(API_KEY_STORAGE));
  const [notice, setNotice] = useState<string | null>(null);
  const route = useHashRoute();
  const api = useMemo(() => (apiKey ? createApiClient(apiKey, fetchFn) : null), [apiKey, fetchFn]);

  const signIn = useCallback(
    (key: string) => {
      queryClient.clear(); // never show data loaded with another key
      sessionStorage.setItem(API_KEY_STORAGE, key);
      setNotice(null);
      setApiKey(key);
    },
    [queryClient],
  );

  const signOut = useCallback((reason: string | null) => {
    sessionStorage.removeItem(API_KEY_STORAGE);
    setNotice(reason);
    setApiKey(null);
  }, []);

  // A 401 from any query or mutation means the key is wrong or revoked: ask for it again.
  useEffect(() => {
    const onError = (error: unknown) => {
      if (isUnauthorized(error)) signOut(REJECTED_NOTICE);
    };
    const unsubscribeQueries = queryClient.getQueryCache().subscribe((event) => {
      if (event.type === "updated" && event.action.type === "error") onError(event.action.error);
    });
    const unsubscribeMutations = queryClient.getMutationCache().subscribe((event) => {
      if (event.type === "updated" && event.action.type === "error") onError(event.action.error);
    });
    return () => {
      unsubscribeQueries();
      unsubscribeMutations();
    };
  }, [queryClient, signOut]);

  return (
    <QueryClientProvider client={queryClient}>
      <div className="mx-auto max-w-4xl p-6">
        <header className="mb-6 flex items-center justify-between">
          <a href="#/" className="text-lg font-semibold">
            event-dispatcher
          </a>
          {api && (
            <button type="button" onClick={() => signOut(null)} className="text-sm text-slate-500 hover:text-slate-900">
              Sign out
            </button>
          )}
        </header>
        {!api ? (
          <ApiKeyForm notice={notice} onSubmit={signIn} />
        ) : route.name === "event" ? (
          <EventDetailContainer api={api} eventId={route.id} />
        ) : (
          <EventListContainer api={api} />
        )}
      </div>
    </QueryClientProvider>
  );
}
