import { afterEach, describe, expect, it } from "vitest";
import { choiceEnv } from "./config.ts";

const NAME = "CONFIG_TEST_CHOICE";

afterEach(() => {
  delete process.env[NAME];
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
