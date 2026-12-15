// Helpers to read and validate environment variables. Each app builds its config once at
// startup with these, so a missing or malformed variable fails fast with a clear message.
import { LOG_LEVELS, type LogLevel } from "./logger.ts";

export function requiredEnv(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing required environment variable ${name}`);
  }
  return value;
}

export function portEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const port = Number(raw);
  if (!Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new Error(`${name} must be a port number between 1 and 65535, got "${raw}"`);
  }
  return port;
}

// A duration in whole milliseconds, greater than zero. Unset or empty means the fallback.
export function durationMsEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const ms = Number(raw);
  if (!Number.isSafeInteger(ms) || ms < 1) {
    throw new Error(`${name} must be a whole number of milliseconds greater than 0, got "${raw}"`);
  }
  return ms;
}

// One of a fixed set of values, such as which implementation to use. Unset or empty means the fallback.
export function choiceEnv<const T extends string>(name: string, choices: readonly T[], fallback: T): T {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const choice = choices.find((candidate) => candidate === raw);
  if (!choice) {
    throw new Error(`${name} must be one of ${choices.join(", ")}, got "${raw}"`);
  }
  return choice;
}

export function logLevelEnv(name = "LOG_LEVEL"): LogLevel {
  const raw = process.env[name] || "info";
  const level = LOG_LEVELS.find((candidate) => candidate === raw);
  if (!level) {
    throw new Error(`${name} must be one of ${LOG_LEVELS.join(", ")}, got "${raw}"`);
  }
  return level;
}
