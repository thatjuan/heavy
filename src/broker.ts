import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { appendFileSync, chmodSync, lstatSync, mkdirSync, unlinkSync } from "node:fs";
import { createConnection, createServer } from "node:net";
import type { Socket } from "node:net";
import { dirname } from "node:path";
import { defaultSocketPath, jobLogPath, loadConfig, reconnectMs } from "./config.ts";
import type { Config } from "./config.ts";
import { budgetNames, encodeMessage, parseClientMessage, readMessages } from "./protocol.ts";
import type { Budget, BrokerMsg, JobRecord, JobRelease, JobView } from "./protocol.ts";

/** Tracks a socket's place in the queue and preserves its enqueue time after a grant. */
type Job = { socket: Socket; id: string; view: JobView; queuedAt: number; priority?: "user" };
const pressureInterval = 5_000;

/** Appends a completed job without making queue operation depend on the log. */
function logJob(path: string, record: JobRecord): void {
  try {
    mkdirSync(dirname(path), { recursive: true });
    appendFileSync(path, JSON.stringify(record) + "\n", { mode: 0o600 });
  } catch (error) {
    console.error(`heavy broker: could not log job: ${error}`);
  }
}

/** Schedules jobs atomically and ties each queued or running job to its socket. */
function makeBroker() {
  let budgets: Config = loadConfig();
  const running = new Map<Socket, Job>();
  const waiting = new Map<Socket, Job>();
  const logPath = jobLogPath();
  const disconnects = new Map<string, NodeJS.Timeout>();
  let advance: { promoted: Job; bypassed: Job } | undefined;
  let pressure = false;
  let checkingPressure = false;
  let checkedPressureAt = -Infinity;
  let pressureTimer: NodeJS.Timeout | undefined;

  /** Returns the running jobs that currently share a budget. */
  function active(budget: Budget): Job[] {
    return [...running.values()].filter(job => job.view.budget === budget);
  }

  /** Records a lease and tells its holder to start. */
  function grant(job: Job, startedAt = Math.max(job.queuedAt, Date.now())): void {
    waiting.delete(job.socket);
    job.view.since = startedAt;
    running.set(job.socket, job);
    job.socket.write(encodeMessage({ type: "granted", grantId: job.id, amount: job.view.amount, queuedAt: job.queuedAt, startedAt }));
  }

  /** Samples memory pressure at most every five seconds and retries held acquires. */
  function holdsAcquires(): boolean {
    if (process.platform !== "darwin" || !budgets.memoryPressureHold || waiting.size === 0) return false;
    if (checkingPressure) return true;
    const remaining = pressureInterval - (performance.now() - checkedPressureAt);
    if (remaining <= 0) {
      clearTimeout(pressureTimer);
      pressureTimer = undefined;
      checkingPressure = true;
      checkedPressureAt = performance.now();
      execFile("sysctl", ["-n", "kern.memorystatus_vm_pressure_level"], { timeout: 1_000 }, (error, stdout) => {
        checkingPressure = false;
        pressure = !error && (stdout.trim() === "2" || stdout.trim() === "4");
        schedule();
      });
      return true;
    }
    if (pressure && !pressureTimer) {
      pressureTimer = setTimeout(() => {
        pressureTimer = undefined;
        schedule();
      }, Math.ceil(remaining)).unref();
    }
    return pressure;
  }

  /** Allows one bypass until the promoted job exits and the displaced job gets its turn. */
  function lineFor(budget: Budget, sessions: Set<string>) {
    const line = [...waiting.values()].filter(job => job.view.budget === budget);
    if (advance && !running.has(advance.promoted.socket) && !waiting.has(advance.bypassed.socket)) advance = undefined;
    if (advance) return { line };
    const first = line.findIndex(job => !sessions.has(job.view.session));
    const bypassed = line[first];
    if (!bypassed || bypassed.priority === "user") return { line };
    const nextUser = line.findIndex(job => job.priority === "user" && !sessions.has(job.view.session));
    if (nextUser <= first) return { line };
    const [promoted] = line.splice(nextUser, 1);
    line.splice(first, 0, promoted);
    return { line, promotion: { promoted, bypassed } };
  }

  /** Grants from the front of each eligible line, stopping at the first job that won't fit. */
  function schedule(): void {
    const hold = holdsAcquires();
    for (const budget of budgetNames) {
      const jobs = active(budget);
      const sessions = new Set(jobs.map(job => job.view.session));
      const total = budgets[budget];
      let used = jobs.reduce((sum, job) => sum + job.view.amount, 0);
      const { line, promotion } = lineFor(budget, sessions);
      for (const job of line) {
        if (hold) break;
        if (sessions.has(job.view.session)) continue;
        if (used + job.view.amount > total) break;
        grant(job);
        if (promotion?.promoted === job) advance = promotion;
        sessions.add(job.view.session);
        used += job.view.amount;
      }
      let ahead = active(budget).length;
      for (const job of line) {
        if (!waiting.has(job.socket)) continue;
        job.socket.write(encodeMessage({ type: "queued", ticket: job.id, ahead, used, total }));
        ahead++;
      }
    }
  }

  /** Removes the lease and records the result once a disconnect can no longer be reclaimed. */
  function release(socket: Socket, completion?: JobRelease): void {
    const job = running.get(socket);
    if (!running.delete(socket) && !waiting.delete(socket)) return;
    if (job && budgets.jobLog) {
      const { budget, amount, session, cwd, cmd, since: startedAt } = job.view;
      const record: JobRecord = {
        budget, amount, session, cwd, cmd, queuedAt: job.queuedAt, startedAt,
        endedAt: Math.max(Date.now(), startedAt), exitStatus: completion?.exitStatus ?? null,
        stopReason: completion ? completion.stopReason ?? null : "disconnected",
      };
      if (completion) logJob(logPath, record);
      else {
        disconnects.set(job.id, setTimeout(() => {
          disconnects.delete(job.id);
          logJob(logPath, record);
        }, reconnectMs).unref());
      }
    }
    schedule();
  }

  /** Captures the current queues in one event-loop turn. */
  function status(): BrokerMsg {
    return {
      type: "status",
      budgets: budgetNames.map(budget => ({
        budget,
        total: budgets[budget],
        used: active(budget).reduce((sum, job) => sum + job.view.amount, 0),
      })),
      running: [...running.values()].map(job => job.view),
      waiting: budgetNames.flatMap(budget => lineFor(budget, new Set(active(budget).map(job => job.view.session))).line.map(job => job.view)),
    };
  }

  return createServer(socket => {
    let finished = false;

    /** Ends the connection after its final response. */
    function end(message?: BrokerMsg, completion?: JobRelease): void {
      finished = true;
      release(socket, completion);
      if (message) socket.end(encodeMessage(message));
      else socket.end();
    }

    socket.on("error", () => socket.destroy());
    socket.on("close", () => release(socket));
    readMessages(socket, value => {
      if (finished) return;
      const message = parseClientMessage(value);
      if (!message) return end({ type: "error", message: "invalid request" });
      if (message.type === "release") return end(undefined, message);
      // Pick up edits to config.json without a broker restart.
      budgets = loadConfig();
      if (message.type === "status") return end(status());
      if (running.has(socket) || waiting.has(socket)) {
        return end({ type: "error", message: "connection already has a request" });
      }

      const { budget, session, label, cwd, cmd, pid } = message;
      const view = { budget, session, label, cwd, cmd, pid, amount: message.amount, since: Date.now() };
      if (message.type === "reclaim") {
        clearTimeout(disconnects.get(message.grantId));
        disconnects.delete(message.grantId);
        grant({ socket, id: message.grantId, view, queuedAt: message.timing?.queuedAt ?? view.since }, message.timing?.startedAt);
      } else {
        view.amount = Math.min(message.amount, budgets[budget]);
        waiting.set(socket, { socket, id: randomUUID(), view, queuedAt: view.since, priority: message.priority });
      }
      schedule();
    });
  });
}

/** Checks that the existing path is a socket and removes it only if it is stale. */
async function removeStaleSocket(path: string): Promise<void> {
  const old = lstatSync(path, { throwIfNoEntry: false });
  if (!old) return;
  if (!old.isSocket()) throw new Error(`${path} is not a socket`);
  const listening = await new Promise<boolean>((resolve, reject) => {
    const probe = createConnection(path);
    probe.once("connect", () => {
      probe.destroy();
      resolve(true);
    });
    probe.once("error", (error: NodeJS.ErrnoException) => {
      if (error.code === "ECONNREFUSED" || error.code === "ENOENT") resolve(false);
      else reject(error);
    });
  });
  if (listening) throw new Error(`another broker is listening at ${path}`);
  const current = lstatSync(path, { throwIfNoEntry: false });
  if (!current) return;
  if (current.ino !== old.ino || current.dev !== old.dev) {
    throw new Error(`${path} changed during startup`);
  }
  unlinkSync(path);
}

/** Prepares the socket directory and starts listening. */
async function main(): Promise<void> {
  const defaultPath = defaultSocketPath();
  const path = process.env.HEAVY_SOCKET || defaultPath;
  const directory = dirname(path);
  const standard = path === defaultPath;
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  if (standard) {
    const info = lstatSync(directory);
    if (!info.isDirectory() || info.uid !== process.getuid?.()) {
      throw new Error(`${directory} must be a directory owned by this user`);
    }
    chmodSync(directory, 0o700);
  }
  await removeStaleSocket(path);
  const broker = makeBroker();
  broker.on("error", (error: Error) => {
    console.error(`heavy broker: ${error.message}`);
    process.exitCode = 1;
  });
  broker.listen(path);
}

await main().catch((error: Error) => {
  console.error(`heavy broker: ${error.message}`);
  process.exitCode = 1;
});
