// A tiny process supervisor. Our processes are crash-only: they exit when they lose the broker and
// expect something to start them again (systemd, Kubernetes). Here the chaos runner plays that
// role, and it also kills them on purpose, always by the PID it spawned.
import { spawn, type ChildProcess } from "node:child_process";
import { createWriteStream, type WriteStream } from "node:fs";

export interface Supervised {
  name: string;
  // SIGKILL, no graceful shutdown: the process gets no chance to finish its work, like a crash or
  // an OOM kill. It is started again after `restartAfterMs`.
  kill(restartAfterMs: number): void;
  // Stops it for good (SIGTERM, then SIGKILL if it does not exit in time).
  stop(): Promise<void>;
  kills(): number;
}

const RESTART_AFTER_EXIT_MS = 1000;
const STOP_TIMEOUT_MS = 5000;

export function supervise(options: {
  name: string;
  script: string; // absolute path of the entry file, run with this Node
  env: Record<string, string>;
  logFile: string;
}): Supervised {
  const log: WriteStream = createWriteStream(options.logFile, { flags: "a" });
  let child: ChildProcess | null = null;
  let stopping = false;
  let restartTimer: NodeJS.Timeout | null = null;
  let nextRestartMs = RESTART_AFTER_EXIT_MS;
  let killCount = 0;

  function start(): void {
    restartTimer = null;
    if (stopping) return;
    const started = spawn(process.execPath, [options.script], {
      env: { ...process.env, ...options.env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    child = started;
    started.stdout?.pipe(log, { end: false });
    started.stderr?.pipe(log, { end: false });
    log.write(`${JSON.stringify({ chaos: "started", name: options.name, pid: started.pid })}\n`);
    started.on("exit", (code, signal) => {
      log.write(`${JSON.stringify({ chaos: "exited", name: options.name, pid: started.pid, code, signal })}\n`);
      if (child === started) child = null;
      if (stopping) return;
      // A crash restarts after a short delay; a chaos kill uses the delay it asked for.
      restartTimer = setTimeout(start, nextRestartMs);
      nextRestartMs = RESTART_AFTER_EXIT_MS;
    });
  }

  start();

  return {
    name: options.name,
    kill(restartAfterMs) {
      if (!child) return; // already down, waiting for its restart
      killCount += 1;
      nextRestartMs = restartAfterMs;
      child.kill("SIGKILL");
    },
    async stop() {
      stopping = true;
      if (restartTimer) clearTimeout(restartTimer);
      const running = child;
      if (running && running.exitCode === null && running.signalCode === null) {
        const exited = new Promise<void>((resolve) => running.once("exit", () => resolve()));
        running.kill("SIGTERM");
        const timer = setTimeout(() => running.kill("SIGKILL"), STOP_TIMEOUT_MS);
        await exited;
        clearTimeout(timer);
      }
      await new Promise<void>((resolve) => log.end(resolve));
    },
    kills: () => killCount,
  };
}
