import { afterEach, describe, expect, it } from "vitest";
import { choiceEnv, durationMsEnv } from "./config.ts";

const NAME = "CONFIG_TEST_CHOICE";

afterEach(() => {
  delete process.env[NAME];
});

describe("durationMsEnv", () => {
  it("returns the fallback when the variable is unset or empty", () => {
    expect(durationMsEnv(NAME, 30_000)).toBe(30_000);
    process.env[NAME] = "";
    expect(durationMsEnv(NAME, 30_000)).toBe(30_000);
  });

  it("returns a whole number of milliseconds", () => {
    process.env[NAME] = "5000";
    expect(durationMsEnv(NAME, 30_000)).toBe(5000);
  });

  it.each(["0", "-1", "1.5", "5s"])("fails fast on %j", (raw) => {
    process.env[NAME] = raw;
    expect(() => durationMsEnv(NAME, 30_000)).toThrow(
      `CONFIG_TEST_CHOICE must be a whole number of milliseconds greater than 0, got "${raw}"`,
    );
  });
});

describe("choiceEnv", () => {
  it("returns the fallback when the variable is unset or empty", () => {
    expect(choiceEnv(NAME, ["postgres", "redis"], "postgres")).toBe("postgres");
    process.env[NAME] = "";
    expect(choiceEnv(NAME, ["postgres", "redis"], "postgres")).toBe("postgres");
  });

  it("returns an allowed value", () => {
    process.env[NAME] = "redis";
    expect(choiceEnv(NAME, ["postgres", "redis"], "postgres")).toBe("redis");
  });

  it("fails fast on a value that is not allowed", () => {
    process.env[NAME] = "memcached";
    expect(() => choiceEnv(NAME, ["postgres", "redis"], "postgres")).toThrow(
      'CONFIG_TEST_CHOICE must be one of postgres, redis, got "memcached"',
    );
  });
});
