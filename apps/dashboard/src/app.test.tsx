import { QueryClient } from "@tanstack/react-query";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import { App } from "./app.tsx";

const API_KEY = "ed_test_key";

interface Call {
  method: string;
  path: string;
  authorization: string | null;
}

type Handler = (call: Call) => { status: number; body: unknown };

// A fake of the API: answers each "METHOD /path" from `routes` and records every call.
function fakeApi(routes: Record<string, Handler | { status: number; body: unknown }>) {
  const calls: Call[] = [];
  const fetchFn: typeof fetch = async (input, init) => {
    const url = new URL(String(input), "http://dashboard.test");
    const call: Call = {
      method: init?.method ?? "GET",
      path: url.pathname + url.search,
      authorization: new Headers(init?.headers).get("authorization"),
    };
    calls.push(call);
    const route = routes[`${call.method} ${call.path}`];
    const answer = typeof route === "function" ? route(call) : (route ?? { status: 404, body: { error: "not_found" } });
    return new Response(JSON.stringify(answer.body), {
      status: answer.status,
      headers: { "content-type": "application/json" },
    });
  };
  return { fetchFn, calls };
}

function renderApp(fetchFn: typeof fetch) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(<App fetchFn={fetchFn} queryClient={queryClient} />);
}

async function signIn() {
  await userEvent.type(screen.getByLabelText("API key"), API_KEY);
  await userEvent.click(screen.getByRole("button", { name: "Open dashboard" }));
}

const event = (id: string, type = "order.paid") => ({ id, type, createdAt: "2026-12-10T12:00:00.000Z" });

const eventDetail = (deliveries: unknown[]) => ({
  id: "evt-1",
  type: "order.paid",
  payload: { orderId: 987 },
  createdAt: "2026-12-10T12:00:00.000Z",
  deliveries,
});

const deadDelivery = {
  id: "dlv-dead",
  endpointId: "end-1",
  url: "https://crm.example/hook",
  replayOf: null,
  status: "dead",
  attemptCount: 2,
  lastAttemptAt: "2026-12-10T12:00:31.000Z",
  attempts: [
    { attemptNumber: 1, statusCode: 503, durationMs: 120, error: null, attemptedAt: "2026-12-10T12:00:01.000Z" },
    { attemptNumber: 2, statusCode: null, durationMs: 10000, error: "timeout after 10000ms", attemptedAt: "2026-12-10T12:00:31.000Z" },
  ],
};

const succeededDelivery = {
  id: "dlv-ok",
  endpointId: "end-2",
  url: "https://billing.example/hook",
  replayOf: null,
  status: "succeeded",
  attemptCount: 1,
  lastAttemptAt: "2026-12-10T12:00:01.000Z",
  attempts: [{ attemptNumber: 1, statusCode: 200, durationMs: 80, error: null, attemptedAt: "2026-12-10T12:00:01.000Z" }],
};

describe("dashboard", () => {
  it("asks for the API key, keeps it for the session, and sends it with every request", async () => {
    const api = fakeApi({ "GET /api/events?limit=20": { status: 200, body: { data: [event("evt-1")], nextCursor: null } } });
    renderApp(api.fetchFn);

    await signIn();

    expect(await screen.findByText("evt-1")).toBeTruthy();
    expect(sessionStorage.getItem("apiKey")).toBe(API_KEY);
    expect(api.calls).toEqual([{ method: "GET", path: "/api/events?limit=20", authorization: `Bearer ${API_KEY}` }]);
  });

  it("starts signed in when the session already has a key", async () => {
    sessionStorage.setItem("apiKey", API_KEY);
    const api = fakeApi({ "GET /api/events?limit=20": { status: 200, body: { data: [event("evt-1")], nextCursor: null } } });

    renderApp(api.fetchFn);

    expect(await screen.findByText("evt-1")).toBeTruthy();
    expect(screen.queryByLabelText("API key")).toBeNull();
  });

  it("loads the next page with the cursor and stops on the last page", async () => {
    sessionStorage.setItem("apiKey", API_KEY);
    const api = fakeApi({
      "GET /api/events?limit=20": { status: 200, body: { data: [event("evt-2")], nextCursor: "cursor-1" } },
      "GET /api/events?limit=20&cursor=cursor-1": { status: 200, body: { data: [event("evt-1")], nextCursor: null } },
    });
    renderApp(api.fetchFn);

    await userEvent.click(await screen.findByRole("button", { name: "Load more" }));

    expect(await screen.findByText("evt-1")).toBeTruthy();
    expect(screen.getByText("evt-2")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull();
  });

  it("opens an event and shows every delivery with its attempts", async () => {
    sessionStorage.setItem("apiKey", API_KEY);
    const api = fakeApi({
      "GET /api/events?limit=20": { status: 200, body: { data: [event("evt-1")], nextCursor: null } },
      "GET /api/events/evt-1": { status: 200, body: eventDetail([succeededDelivery, deadDelivery]) },
    });
    renderApp(api.fetchFn);

    await userEvent.click(await screen.findByText("evt-1"));

    const dead = await screen.findByRole("article", { name: "https://crm.example/hook" });
    expect(within(dead).getByText("dead")).toBeTruthy();
    expect(within(dead).getByText("503")).toBeTruthy();
    expect(within(dead).getByText("timeout after 10000ms")).toBeTruthy();
    const succeeded = screen.getByRole("article", { name: "https://billing.example/hook" });
    expect(within(succeeded).getByText("succeeded")).toBeTruthy();
    expect(within(succeeded).getByText("200")).toBeTruthy();
    expect(window.location.hash).toBe("#/events/evt-1");
  });

  it("offers replay only for dead deliveries, and shows the replay after it is queued", async () => {
    sessionStorage.setItem("apiKey", API_KEY);
    window.location.hash = "#/events/evt-1";
    let replayed = false;
    const replay = { ...deadDelivery, id: "dlv-replay", replayOf: "dlv-dead", status: "pending", attemptCount: 0, lastAttemptAt: null, attempts: [] };
    const api = fakeApi({
      "GET /api/events/evt-1": () => ({
        status: 200,
        body: eventDetail(replayed ? [succeededDelivery, deadDelivery, replay] : [succeededDelivery, deadDelivery]),
      }),
      "POST /api/deliveries/dlv-dead/replay": () => {
        replayed = true;
        return { status: 202, body: replay };
      },
    });
    renderApp(api.fetchFn);

    const dead = await screen.findByRole("article", { name: "https://crm.example/hook" });
    const succeeded = screen.getByRole("article", { name: "https://billing.example/hook" });
    expect(within(succeeded).queryByRole("button", { name: "Replay" })).toBeNull();

    await userEvent.click(within(dead).getByRole("button", { name: "Replay" }));

    expect(await screen.findByText("Replay of dlv-dead")).toBeTruthy();
    expect(api.calls.filter((call) => call.method === "POST")).toEqual([
      { method: "POST", path: "/api/deliveries/dlv-dead/replay", authorization: `Bearer ${API_KEY}` },
    ]);
  });

  it("asks for the key again when the API rejects it", async () => {
    sessionStorage.setItem("apiKey", "ed_revoked");
    const api = fakeApi({ "GET /api/events?limit=20": { status: 401, body: { error: "unauthorized" } } });
    renderApp(api.fetchFn);

    expect(await screen.findByLabelText("API key")).toBeTruthy();
    expect(screen.getByRole("alert").textContent).toContain("The API key was rejected");
    expect(sessionStorage.getItem("apiKey")).toBeNull();
  });

  it("shows an error when the API fails", async () => {
    sessionStorage.setItem("apiKey", API_KEY);
    const api = fakeApi({ "GET /api/events?limit=20": { status: 500, body: { error: "internal_error" } } });
    renderApp(api.fetchFn);

    await waitFor(() => expect(screen.getByRole("alert").textContent).toContain("internal_error"));
  });
});
