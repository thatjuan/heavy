import { readFileSync } from "node:fs";
import { cpus, homedir, userInfo } from "node:os";
import { join } from "node:path";
import type { Budget } from "./protocol.ts";

/** Holds budget capacities and broker settings. */
export type Config = Record<Budget, number> & { memoryPressureHold: boolean; jobLog: boolean };

/** Leaves two cores for everything outside heavy. One screen step runs at a time. */
export const defaultConfig: Config = {
  cpu: Math.max(1, cpus().length - 2),
  screen: 1,
  memoryPressureHold: true,
  jobLog: true,
};

/** Returns heavy's config directory, honoring XDG_CONFIG_HOME. */
export function configDir(): string {
  return join(process.env.XDG_CONFIG_HOME || join(homedir(), ".config"), "heavy");
}

/** Loads config.json, keeping the default for any key that is missing or invalid. */
export function loadConfig(): Config {
  let config: unknown;
  try {
    config = JSON.parse(readFileSync(join(configDir(), "config.json"), "utf8"));
  } catch {
    return defaultConfig;
  }
  if (typeof config !== "object" || config === null) return defaultConfig;
  return {
    cpu: "cpu" in config && typeof config.cpu === "number" && Number.isSafeInteger(config.cpu) && config.cpu >= 1
      ? config.cpu : defaultConfig.cpu,
    screen: defaultConfig.screen,
    memoryPressureHold: !("memoryPressureHold" in config && config.memoryPressureHold === false),
    jobLog: !("jobLog" in config && config.jobLog === false),
  };
}

/** Returns the socket path in the current user's private directory. */
export function defaultSocketPath(): string {
  return `/tmp/heavy-${userInfo().uid}/broker.sock`;
}

/** Returns the broker's log of finished jobs. */
export function jobLogPath(): string {
  if (process.platform === "darwin") return join(homedir(), "Library/Logs/heavy-jobs.jsonl");
  return join(process.env.XDG_STATE_HOME || join(homedir(), ".local/state"), "heavy/jobs.jsonl");
}

/** Gives a running client time to reclaim its lease after a disconnect. */
export const reconnectMs = 30_000;
