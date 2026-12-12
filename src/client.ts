import { spawn, spawnSync } from "node:child_process";
import { accessSync, constants as fs, existsSync, readFileSync, realpathSync, statSync } from "node:fs";
import { createConnection } from "node:net";
import { constants, homedir, hostname } from "node:os";
import { basename, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { defaultSocketPath, jobLogPath, loadConfig, reconnectMs } from "./config.ts";
import { encodeMessage, isBudget, isJobTiming, readMessages } from "./protocol.ts";
import type { BrokerMsg, Budget, ClientMsg, JobRelease, JobRequest, JobTiming } from "./protocol.ts";

type CommandPlan =
  | { kind: "direct"; command: string[] }
  | { kind: "queue"; budget: "cpu" | "screen"; command: string[]; amount: number; minutes: number; priority?: "user" }
  | { kind: "status" }
  | { kind: "stats"; sinceMs: number }
  | { kind: "usage" };
type QueuedPlan = Extract<CommandPlan, { kind: "queue" }>;

const xcodeLight = new Set([
  "-version", "-list", "-help", "-usage", "-license", "-checkFirstLaunchStatus",
  "-runFirstLaunch", "-importPlatform", "-resolvePackageDependencies", "-exportArchive",
  "-create-xcframework", "-exportLocalizations", "-importLocalizations",
]);
const swiftLight = new Set(["--help", "-h", "--show-bin-path", "--version"]);
const signals = ["SIGTERM", "SIGINT", "SIGHUP"] as const;
const connectMs = 2_000;

/** Writes a queue diagnostic without touching the command's stdout. */
function note(message: string): void {
  console.error(`heavy: ${message}`);
}

/** Parses a positive whole CPU share. */
function cpuAmount(value: string | undefined): number | undefined {
  if (!value || !/^\d+$/.test(value)) return;
  const amount = Number(value);
  if (amount >= 1) return Math.min(amount, Number.MAX_SAFE_INTEGER);
}

/** Parses a positive lookback window in seconds, minutes, hours or days. */
function statsWindow(value: string | undefined): number | undefined {
  const match = value?.match(/^(\d+)([smhd])$/);
  if (!match) return;
  const units = new Map([["s", 1_000], ["m", 60_000], ["h", 3_600_000], ["d", 86_400_000]]);
  const milliseconds = Number(match[1]) * (units.get(match[2]) ?? 0);
  if (Number.isSafeInteger(milliseconds) && milliseconds > 0) return milliseconds;
}

/** Finds a caller's parallelism flag and reads a separate or attached value. */
function explicitJobs(args: string[]): { amount?: number } | undefined {
  for (const [index, arg] of args.entries()) {
    if (arg === "-jobs" || arg === "--jobs" || arg === "-j") {
      return { amount: cpuAmount(args[index + 1]) };
    }
    const attached = /^(?:-jobs=|--jobs=|-j=?)(\d+)$/.exec(arg);
    if (attached) return { amount: cpuAmount(attached[1]) };
  }
}

/** Plans the command and its CPU share without contacting the broker. Shim commands start with the bare tool name. */
export function planCommand(invokedAs: string, args: string[], cpu: number): CommandPlan {
  const buildShare = Math.max(1, Math.floor(cpu / 2));
  if (invokedAs === "xcodebuild") {
    const command = ["xcodebuild", ...args];
    if (args.some(arg => xcodeLight.has(arg) || /^-(?:show|find|download)/.test(arg))) {
      return { kind: "direct", command };
    }
    const test = args.includes("test") || args.includes("test-without-building");
    const share = test ? Math.max(1, Math.floor(cpu / 4)) : buildShare;
    const jobs = explicitJobs(args);
    if (!jobs) command.push("-jobs", String(share));
    return { kind: "queue", budget: "cpu", command, amount: Math.min(jobs?.amount ?? share, cpu), minutes: test ? 180 : 60 };
  }

  if (invokedAs === "swift") {
    const [subcommand, ...options] = args;
    const command = ["swift", ...args];
    if ((subcommand !== "build" && subcommand !== "test") || args.some(arg => swiftLight.has(arg))) {
      return { kind: "direct", command };
    }
    const jobs = explicitJobs(options);
    if (!jobs) command.splice(2, 0, "-j", String(buildShare));
    return { kind: "queue", budget: "cpu", command, amount: Math.min(jobs?.amount ?? buildShare, cpu), minutes: 60 };
  }

  if (args[0] === "status") return { kind: "status" };
  if (args[0] === "stats") {
    const sinceMs = args.length === 1 ? 86_400_000
      : args.length === 3 && args[1] === "--since" ? statsWindow(args[2]) : undefined;
    return sinceMs === undefined ? { kind: "usage" } : { kind: "stats", sinceMs };
  }
  if (args[0] !== "run") return { kind: "usage" };
  let command = args.slice(1);
  let explicit: number | undefined;
  let priority: "user" | undefined;
  let screen = false;
  while (command[0] === "--cpu" || command[0] === "--priority" || command[0] === "--screen") {
    if (command[0] === "--screen") {
      // --screen takes no value, so drop one argument and leave the two-argument step below.
      if (screen || explicit !== undefined) return { kind: "usage" };
      screen = true;
      command = command.slice(1);
      continue;
    }
    if (command[0] === "--cpu") {
      if (explicit !== undefined || screen) return { kind: "usage" };
      explicit = cpuAmount(command[1]);
      if (explicit === undefined) return { kind: "usage" };
    } else {
      if (priority || command[1] !== "user") return { kind: "usage" };
      priority = "user";
    }
    command = command.slice(2);
  }
  if (command[0] === "--") command = command.slice(1);
  if (!command.length) return { kind: "usage" };
  // A screen step holds the host's only screen unit, so it gets a short limit.
  if (screen) return { kind: "queue", budget: "screen", command, amount: 1, minutes: 15, priority };
  return { kind: "queue", budget: "cpu", command, amount: Math.min(explicit ?? buildShare, cpu), minutes: 60, priority };
}

/** Reads process information even in shells that can't signal the agent. */
function ps(pid: number, field: string): string | undefined {
  const result = spawnSync("/bin/ps", ["-ww", "-o", `${field}=`, "-p", String(pid)], {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "ignore"],
  });
  if (result.status === 0) return result.stdout.trim();
}

/** Finds the nearest agent, using the tool shell below a shared Codex app-server. */
function ownerPid(parent: number): number {
  let below = parent;
  for (let pid = parent; pid > 1; pid = Number(ps(pid, "ppid"))) {
    const name = ps(pid, "comm");
    if (!name) break;
    if (/^(?:claude|codex)/.test(basename(name))) {
      return ` ${ps(pid, "args") ?? ""} `.includes(" app-server ") ? below : pid;
    }
    below = pid;
  }
  return parent;
}

/** Names the variable that marks a granted job's processes, so nested calls to the same budget run directly. */
const jobVariable = { cpu: "HEAVY_JOB", screen: "HEAVY_SCREEN_JOB" } as const;

/** Keeps the command's shell exit convention for signals and spawn failures. */
function startChild(command: string[], grant?: { id: string; budget: QueuedPlan["budget"] }) {
  const [file, ...args] = command;
  const queued = grant !== undefined;
  const child = spawn(file, args, {
    detached: queued,
    stdio: [queued ? "ignore" : "inherit", "inherit", "inherit"],
    env: grant ? { ...process.env, [jobVariable[grant.budget]]: grant.id } : process.env,
  });
  const done = new Promise<number>(resolve => {
    child.once("error", (error: NodeJS.ErrnoException) => {
      note(error.message);
      resolve(error.code === "ENOENT" ? 127 : 126);
    });
    child.once("exit", (code, signal) => resolve(signal ? 128 + constants.signals[signal] : code ?? 1));
  });
  return { child, done };
}

/** Runs without a lease, keeping stdin and forwarding signals from the caller. */
async function runDirect(command: string[]): Promise<number> {
  const { child, done } = startChild(command);
  const forward = (signal: NodeJS.Signals) => child.kill(signal);
  for (const signal of signals) process.on(signal, forward);
  try {
    return await done;
  } finally {
    for (const signal of signals) process.off(signal, forward);
  }
}

/** Returns whether the job's process group still exists and optionally signals it. */
function signalGroup(pid: number, signal: NodeJS.Signals | 0): boolean {
  try {
    process.kill(-pid, signal);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === "EPERM";
  }
}

/** Runs a granted command and waits for all processes in its group to exit. */
function startJob(command: string[], grant: { id: string; budget: QueuedPlan["budget"] }) {
  const { child, done } = startChild(command, grant);
  const pid = child.pid;
  const started = Date.now();
  let killTimer: NodeJS.Timeout | undefined;
  let stopReason: string | undefined;
  const gone = done.then(async code => {
    if (pid !== undefined) {
      while (signalGroup(pid, 0)) await delay(150);
    }
    clearTimeout(killTimer);
    return { type: "release", exitStatus: code, stopReason } satisfies JobRelease;
  });

  /** Asks the whole job to stop and escalates after ten seconds if needed. */
  function stop(reason: string): void {
    if (pid === undefined || killTimer || !signalGroup(pid, "SIGTERM")) return;
    stopReason = reason;
    note(`stopped the job because ${reason}`);
    killTimer = setTimeout(() => signalGroup(pid, "SIGKILL"), 10_000);
  }

  return { started, gone, stop };
}

/** Exchanges messages until the socket closes or the caller cancels. */
function exchange(
  path: string,
  request: ClientMsg,
  receive: (message: BrokerMsg) => boolean,
  signal?: AbortSignal,
  timeout = connectMs,
  completion?: () => JobRelease | undefined,
): Promise<void> {
  if (signal?.aborted) return Promise.resolve();
  return new Promise(resolve => {
    const socket = createConnection(path);
    let timer = setTimeout(() => socket.destroy(), timeout);
    /** Sends a final result on a live lease or cancels a pending request. */
    function abort(): void {
      const release = completion?.();
      if (!release || socket.connecting || !socket.writable) {
        socket.destroy();
        return;
      }
      clearTimeout(timer);
      timer = setTimeout(() => socket.destroy(), connectMs);
      socket.end(encodeMessage(release));
    }
    signal?.addEventListener("abort", abort, { once: true });
    socket.on("error", () => socket.destroy());
    socket.on("close", () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", abort);
      resolve();
    });
    socket.once("connect", () => socket.write(encodeMessage(request)));
    readMessages(socket, value => {
      if (socket.destroyed) return;
      if (typeof value !== "object" || value === null || !("type" in value) || !receive(value as BrokerMsg)) {
        socket.destroy();
      } else {
        clearTimeout(timer);
      }
    });
  });
}

/** Reports that a command will run directly because no broker is available. */
function unavailable(path: string): void {
  note(`the queue isn't running (no broker at ${path}); running without it`);
}

/** Formats an age in whole minutes. */
function age(since: number): string {
  return `${Math.floor((Date.now() - since) / 60_000)}m`;
}

/** Holds the lease for the process group's lifetime and reconnects after a broker restart. */
async function runQueued(plan: QueuedPlan, path: string): Promise<number> {
  if (ps(process.pid, "pid") === undefined) {
    note("cannot run ps; running without the queue");
    return runDirect(plan.command);
  }
  const owner = ownerPid(process.ppid);
  const request: JobRequest = {
    budget: plan.budget,
    amount: plan.amount,
    session: process.env.CLAUDE_CODE_SESSION_ID || process.env.CODEX_THREAD_ID || `pid:${owner}`,
    label: basename(plan.command[0]),
    cwd: process.cwd(),
    cmd: plan.command.join(" ").replace(/\n/g, " "),
    pid: process.pid,
  };
  const lifetime = new AbortController();
  const queuedSince = Date.now();
  const override = process.env.HEAVY_MINS;
  const minutes = Number(override);
  const limit = override && Number.isFinite(minutes) && minutes >= 0 ? minutes : plan.minutes;
  let latest: Extract<BrokerMsg, { type: "queued" }> | undefined;
  let grantId: string | undefined;
  let timing: JobTiming | undefined;
  let completion: JobRelease | undefined;
  let job: ReturnType<typeof startJob> | undefined;
  let result = 75;
  let fallback = false;

  /** Stops the group on a caller signal, or drops the request if it's still waiting. */
  function interrupt(signal: NodeJS.Signals): void {
    if (job) job.stop(`its caller received ${signal}`);
    else {
      result = 128 + constants.signals[signal];
      lifetime.abort();
    }
  }

  /** Checks the owner and enforces the time limit, including during a reconnect. */
  function checkJob(): void {
    if (ps(owner, "pid") === undefined) {
      if (job) job.stop("its caller exited");
      else {
        note("the agent that queued this left; dropping it");
        lifetime.abort();
      }
    } else if (job && Date.now() - job.started >= limit * 60_000) {
      job.stop(`it passed the ${limit}m limit (HEAVY_MINS=n raises it)`);
    }
  }

  /** Prints the most recent queue position at the usual cadence. */
  function reportQueue(): void {
    if (!latest || job) return;
    note(`in line on ${hostname().split(".")[0]} for ${age(queuedSince)}, behind ${latest.ahead} job(s) in the ${request.budget} budget, which has ${latest.total} ${latest.total === 1 ? "unit" : "units"}. This is not an error or a hang: it starts on its own. Do not kill or rerun it.`);
  }

  for (const signal of signals) process.on(signal, interrupt);
  const watchdog = setInterval(checkJob, 5_000);
  let reports: NodeJS.Timeout | undefined;
  const firstReport = setTimeout(() => {
    reportQueue();
    reports = setInterval(reportQueue, 60_000);
  }, 3_000);
  try {
    checkJob();
    let retryUntil: number | undefined;
    while (!lifetime.signal.aborted) {
      let acknowledged = false;
      const message: ClientMsg = grantId
        ? { type: "reclaim", grantId, timing, ...request }
        : { type: "acquire", priority: plan.priority, ...request };
      const timeout = retryUntil === undefined ? connectMs : Math.min(connectMs, retryUntil - Date.now());
      await exchange(path, message, reply => {
        if (reply.type === "queued" && !job) {
          acknowledged = true;
          latest = reply;
          return true;
        }
        if (reply.type !== "granted" || typeof reply.grantId !== "string" || !reply.grantId) return false;
        if (job && reply.grantId !== grantId) return false;
        acknowledged = true;
        if (!job) {
          grantId = reply.grantId;
          if (Number.isSafeInteger(reply.amount) && reply.amount > 0) request.amount = reply.amount;
          if (isJobTiming(reply)) timing = { queuedAt: reply.queuedAt, startedAt: reply.startedAt };
          if (Date.now() - queuedSince >= 5_000) note(`starting after ${age(queuedSince)} in line`);
          job = startJob(plan.command, { id: grantId, budget: plan.budget });
          void job.gone.then(release => {
            completion = release;
            result = release.exitStatus;
            lifetime.abort();
          });
        }
        return true;
      }, lifetime.signal, timeout, () => completion);

      if (lifetime.signal.aborted) break;
      if (acknowledged) retryUntil = Date.now() + reconnectMs;
      if (retryUntil === undefined || Date.now() >= retryUntil) {
        if (job) await job.gone;
        else {
          unavailable(path);
          fallback = true;
        }
        break;
      }
      await delay(Math.min(250, retryUntil - Date.now()), undefined, { signal: lifetime.signal }).catch(() => {});
    }
  } finally {
    clearInterval(watchdog);
    clearTimeout(firstReport);
    clearInterval(reports);
    for (const signal of signals) process.off(signal, interrupt);
  }
  return fallback ? runDirect(plan.command) : result;
}

/** Formats the median and nearest-rank p90 for a set of durations. */
function percentiles(milliseconds: number[]): string {
  const sorted = milliseconds.toSorted((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  const median = (sorted[middle] + sorted[Math.floor((sorted.length - 1) / 2)]) / 2;
  const p90 = sorted[Math.ceil(sorted.length * 0.9) - 1];
  return `median ${(median / 1_000).toFixed(2)}s, p90 ${(p90 / 1_000).toFixed(2)}s`;
}

/** Summarizes completed leases in the requested window without contacting the broker. */
function showStats(sinceMs: number): number {
  let log: string;
  try {
    log = readFileSync(jobLogPath(), "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
      note(`could not read job log: ${error}`);
      return 1;
    }
    log = "";
  }
  const since = Date.now() - sinceMs;
  const groups = new Map<Budget, { waits: number[]; runs: number[]; reasons: Map<string, number> }>();
  for (const line of log.split("\n")) {
    if (!line.trim()) continue;
    let entry: unknown;
    try {
      entry = JSON.parse(line);
    } catch {
      continue;
    }
    if (!isJobTiming(entry) || !("budget" in entry) || !isBudget(entry.budget) ||
        !("endedAt" in entry) || typeof entry.endedAt !== "number" || !Number.isSafeInteger(entry.endedAt) ||
        entry.endedAt < Math.max(entry.startedAt, since)) continue;
    const group = groups.get(entry.budget) ?? { waits: [], runs: [], reasons: new Map<string, number>() };
    group.waits.push(entry.startedAt - entry.queuedAt);
    group.runs.push(entry.endedAt - entry.startedAt);
    if ("stopReason" in entry && typeof entry.stopReason === "string" && entry.stopReason) {
      group.reasons.set(entry.stopReason, (group.reasons.get(entry.stopReason) ?? 0) + 1);
    }
    groups.set(entry.budget, group);
  }
  if (groups.size === 0) console.log("heavy: no finished jobs in this time window");
  for (const [budget, { waits, runs, reasons }] of groups) {
    const count = `${runs.length} ${runs.length === 1 ? "job" : "jobs"}`;
    console.log(`${budget} (${count}): wait ${percentiles(waits)} | run ${percentiles(runs)}`);
    console.log(`  Stop reasons: ${[...reasons].sort(([a], [b]) => a.localeCompare(b))
      .map(([reason, count]) => `${count} × ${reason}`).join(", ") || "none"}`);
  }
  return 0;
}

/** Prints each budget's use and the running and waiting jobs. */
async function showStatus(path: string): Promise<number> {
  let received = false;
  await exchange(path, { type: "status" }, reply => {
    if (reply.type !== "status") return false;
    received = true;
    for (const budget of reply.budgets) {
      console.log(`${budget.budget} ${budget.used}/${budget.total}`);
    }
    if (reply.running.length + reply.waiting.length === 0) {
      console.log("heavy: nothing running or waiting");
      return true;
    }
    console.log("BUDGET AMOUNT STATE   AGE SESSION      DIR  CMD");
    const home = homedir();
    for (const [state, jobs] of [["run", reply.running], ["wait", reply.waiting]] as const) {
      for (const job of jobs) {
        const directory = job.cwd === home || job.cwd.startsWith(home + "/")
          ? "~" + job.cwd.slice(home.length)
          : job.cwd;
        console.log(
          `${job.budget.padEnd(6)} ${String(job.amount).padStart(6)} ${state.padEnd(5)} ${age(job.since).padStart(5)} ` +
          `${job.session.slice(0, 12).padEnd(12)} ${directory}  ${job.cmd.slice(0, 120)}`,
        );
      }
    }
    return true;
  });
  if (received) return 0;
  note(`the queue isn't running (no broker at ${path})`);
  return 1;
}

/** Finds the real tool on PATH, skipping the shims that link to heavy's launcher. */
function findTool(name: string): string | undefined {
  for (const directory of (process.env.PATH ?? "").split(":")) {
    if (!directory) continue;
    const candidate = join(directory, name);
    try {
      accessSync(candidate, fs.X_OK);
      if (statSync(candidate).isFile() && basename(realpathSync(candidate)) !== "heavy") return candidate;
    } catch {
      // Not here; keep looking.
    }
  }
}

const usage = "usage: heavy status | heavy stats [--since 24h] | heavy run [--cpu n | --screen] [--priority user] [--] cmd...";

/** Dispatches the heavy CLI and the xcodebuild and swift shims. */
async function main(): Promise<number> {
  const args = process.argv.slice(2);
  const path = process.env.HEAVY_SOCKET || defaultSocketPath();
  const invokedAs = process.env.HEAVY_AS ?? "heavy";
  if (invokedAs === "heavy" && ["help", "-h", "--help"].includes(args[0] ?? "")) {
    console.log(usage);
    return 0;
  }
  const plan = planCommand(invokedAs, args, loadConfig().cpu);
  if ((plan.kind === "direct" || plan.kind === "queue") && invokedAs !== "heavy") {
    const tool = findTool(invokedAs);
    if (!tool) {
      note(`can't find the real ${invokedAs} on PATH`);
      return 127;
    }
    plan.command[0] = tool;
  }
  switch (plan.kind) {
    case "direct":
      return runDirect(plan.command);
    case "queue":
      if (process.env.HEAVY_OFF === "1" || process.env[jobVariable[plan.budget]] !== undefined) return runDirect(plan.command);
      return runQueued(plan, path);
    case "status":
      return showStatus(path);
    case "stats":
      return showStats(plan.sinceMs);
    case "usage":
      note(usage);
      return 64;
  }
}

if (process.argv[1] && existsSync(process.argv[1]) &&
    import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  process.exitCode = await main();
}
