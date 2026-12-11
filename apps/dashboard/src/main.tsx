import { QueryClient } from "@tanstack/react-query";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./app.tsx";
import { ApiError } from "./api.ts";
import "./index.css";

const queryClient = new QueryClient({
  defaultOptions: {
    // Retry only what can change on its own (network, 5xx); a 4xx answers the same every time.
    queries: { retry: (failures, error) => !(error instanceof ApiError && error.status < 500) && failures < 2 },
  },
});

const root = document.getElementById("root");
if (!root) throw new Error("index.html has no #root element");

createRoot(root).render(
  <StrictMode>
    <App fetchFn={window.fetch.bind(window)} queryClient={queryClient} />
  </StrictMode>,
);
