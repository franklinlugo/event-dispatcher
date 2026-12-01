import { defineConfig } from "vitest/config";

// Load .env for local runs. CI sets the variables directly, so only a missing file is ignored.
try {
  process.loadEnvFile(".env");
} catch (error) {
  if (!(error instanceof Error && "code" in error && error.code === "ENOENT")) throw error;
}

export default defineConfig({
  test: {
    // Creates the test database (if needed), resets it, and applies migrations once per run.
    globalSetup: ["./packages/shared/src/db/test-database.ts"],
    // Integration test files share one database, so they must not run at the same time.
    fileParallelism: false,
  },
});
