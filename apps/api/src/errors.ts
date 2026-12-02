import type { ErrorRequestHandler, Response } from "express";
import type { z } from "zod";
import type { Logger } from "@event-dispatcher/shared/logger";

export function sendInvalidRequest(res: Response, error: z.ZodError): void {
  res.status(400).json({
    error: "invalid_request",
    details: error.issues.map((issue) => ({ path: issue.path.join("."), message: issue.message })),
  });
}

// Last middleware. Client errors raised by Express itself (e.g. malformed JSON) keep their
// 4xx status; anything else is an unexpected failure: log it and hide the details.
export function errorHandler(logger: Logger): ErrorRequestHandler {
  return (error: unknown, req, res, _next) => {
    const status = typeof error === "object" && error !== null && "status" in error ? error.status : undefined;
    if (typeof status === "number" && status >= 400 && status < 500) {
      res.status(status).json({ error: "invalid_request" });
      return;
    }

    logger.error("unhandled request error", {
      method: req.method,
      path: req.path,
      tenantId: res.locals.tenantId,
      error: error instanceof Error ? error.message : String(error),
    });
    res.status(500).json({ error: "internal_error" });
  };
}
