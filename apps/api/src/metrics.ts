// HTTP metrics for the API: one histogram of request durations. Its _count series is also the
// request counter, so a separate counter would only duplicate it.
//
// The route label is the route pattern ("/events/:id"), never the actual path: ids in the path
// would create one time series per id. Requests that match no route share the label "unmatched".
import type { Request, RequestHandler } from "express";
import { Histogram, type Registry } from "prom-client";

// Upper bounds in seconds: most requests are a few milliseconds; a slow database shows up above 0.25.
const BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5];

export function httpMetrics(registry: Registry): RequestHandler {
  const duration = new Histogram({
    name: "http_request_duration_seconds",
    help: "Duration of HTTP requests, by method, route pattern and status code.",
    labelNames: ["method", "route", "status_code"],
    buckets: BUCKETS,
    registers: [registry],
  });
  return (req, res, next) => {
    const stop = duration.startTimer();
    res.on("finish", () => stop({ method: req.method, route: routeLabel(req), status_code: res.statusCode }));
    next();
  };
}

// Read when the response finishes: by then Express has set the matched route, if any. A request
// answered by middleware mounted on a path (e.g. authentication on /events) has no route but keeps
// that mount path in baseUrl. Mount paths and route patterns are fixed strings, never ids.
function routeLabel(req: Request): string {
  const routePath: unknown = req.route?.path;
  const pattern = req.baseUrl + (typeof routePath === "string" ? routePath : "");
  if (pattern === "") return "unmatched";
  return pattern.length > 1 && pattern.endsWith("/") ? pattern.slice(0, -1) : pattern;
}
