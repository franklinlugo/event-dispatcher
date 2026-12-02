// Structured JSON logger: one object per line on stdout (errors on stderr).
// Never pass secrets, signing keys, or full payloads in the context.
export const LOG_LEVELS = ["debug", "info", "warn", "error"] as const;
export type LogLevel = (typeof LOG_LEVELS)[number];
export type LogContext = Record<string, unknown>;

export interface Logger {
  debug(msg: string, context?: LogContext): void;
  info(msg: string, context?: LogContext): void;
  warn(msg: string, context?: LogContext): void;
  error(msg: string, context?: LogContext): void;
}

export function createLogger(minLevel: LogLevel = "info"): Logger {
  const minRank = LOG_LEVELS.indexOf(minLevel);

  const write = (level: LogLevel, msg: string, context: LogContext = {}): void => {
    if (LOG_LEVELS.indexOf(level) < minRank) return;
    const line = JSON.stringify({ level, time: new Date().toISOString(), msg, ...context });
    if (level === "error") console.error(line);
    else console.log(line);
  };

  return {
    debug: (msg, context) => write("debug", msg, context),
    info: (msg, context) => write("info", msg, context),
    warn: (msg, context) => write("warn", msg, context),
    error: (msg, context) => write("error", msg, context),
  };
}
