import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createConnection } from "node:net";
import { dirname, join } from "node:path";
import { test } from "node:test";
import type { TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { planCommand } from "../src/client.ts";
import { encodeMessage, readMessages } from "../src/protocol.ts";
import type { BrokerMsg, Budget, ClientMsg, JobRecord, JobRequest } from "../src/protocol.ts";

const brokerFile = fileURLToPath(new URL("../src/broker.ts", import.meta.url));
const clientFile = fileURLToPath(new URL("../src/client.ts", import.meta.url));

/** Waits for a test condition with a bounded deadline. */
async function waitFor<T>(read: () => T | undefined | Promise<T | undefined>, timeout = 3_000): Promise<T> {
  const deadline = Date.now() + timeout;
  do {
    const result = await read();
    if (result !== undefined) return result;
    await delay(25);
  } while (Date.now() < deadline);
  assert.fail(`condition not met within ${timeout}ms`);
}

/** Makes an isolated home and socket and cleans up processes before removing them. */
function fixture(t: TestContext, settings: { memoryPressureHold?: boolean; jobLog?: boolean } = {}) {
  const home = mkdtempSync("/tmp/hvy-");
  const path = join(home, "broker.sock");
  const config = join(home, ".config/heavy");
  const pressureLevel = join(home, "pressure");
  const pressureReads = join(home, "pressure-reads");
  const log = join(home, "Library/Logs/heavy-jobs.jsonl");
  mkdirSync(config, { recursive: true });
  writeFileSync(join(config, "config.json"), JSON.stringify({ cpu: 16, memoryPressureHold: false, ...settings }));
  if (settings.memoryPressureHold) {
    writeFileSync(pressureReads, "");
    writeFileSync(join(home, "sysctl"), `#!/bin/sh
[ "$*" = '-n kern.memorystatus_vm_pressure_level' ] || exit 1
level=$(/bin/cat "$HOME/pressure") || exit 1
printf '\\n' >> "$HOME/pressure-reads"
printf '%s\\n' "$level"
`, { mode: 0o700 });
  }
  const env = {
    ...process.env,
    HOME: home,
    HEAVY_SOCKET: path,
    XDG_CONFIG_HOME: undefined,
    HEAVY_AS: "heavy",
    HEAVY_OFF: undefined,
    HEAVY_JOB: undefined,
    HEAVY_MINS: undefined,
    CLAUDE_CODE_SESSION_ID: undefined,
    CODEX_THREAD_ID: "test-session",
    PATH: `${home}:${process.env.PATH ?? "/usr/bin:/bin"}`,
  };
  const cleanup: (() => void | Promise<void>)[] = [];
  const stopJobs: (() => void)[] = [];
  t.after(async () => {
    try {
      for (const stop of stopJobs) stop();
      for (const action of cleanup.reverse()) await action();
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  /** Starts a Node process and records its output and exit status. */
  function node(args: string[]) {
    const proc = spawn(process.execPath, args, { env, stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    proc.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    proc.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    const done = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(resolve => {
      proc.once("close", (code, signal) => resolve({ code, signal }));
    });
    cleanup.push(async () => {
      if (proc.exitCode === null && proc.signalCode === null) proc.kill("SIGKILL");
      await done;
    });
    return { proc, done, stdout: () => stdout, stderr: () => stderr };
  }

  /** Asks the broker for a snapshot, or returns undefined if it is still starting. */
  function tryStatus(): Promise<Extract<BrokerMsg, { type: "status" }> | undefined> {
    return new Promise(resolve => {
      const socket = createConnection(path);
      socket.setTimeout(500, () => socket.destroy());
      socket.on("error", () => socket.destroy());
      socket.on("close", () => resolve(undefined));
      socket.on("connect", () => socket.write(encodeMessage({ type: "status" })));
      readMessages(socket, value => {
        const message = value as BrokerMsg;
        if (message.type === "status") resolve(message);
        socket.destroy();
      });
    });
  }

  /** Starts a broker and waits until it can serve a status request. */
  async function broker() {
    const child = node([brokerFile]);
    await waitFor(() => {
      assert.equal(child.proc.exitCode, null, child.stderr());
      return tryStatus();
    });
    return child;
  }

  /** Sends a request and records replies until told to release or disconnect. */
  function peer(session: string, amount: number, options: { priority?: "user"; grantId?: string; budget?: Budget } = {}) {
    const socket = createConnection(path);
    const replies: BrokerMsg[] = [];
    socket.on("error", () => socket.destroy());
    readMessages(socket, value => replies.push(value as BrokerMsg));
    cleanup.push(() => { socket.destroy(); });
    socket.once("connect", () => {
      const request: JobRequest = {
        budget: options.budget ?? "cpu", amount, session, label: session, cwd: home,
        cmd: "sleep", pid: process.pid,
      };
      const message: ClientMsg = options.grantId
        ? { type: "reclaim", ...request, grantId: options.grantId }
        : { type: "acquire", ...request, priority: options.priority };
      socket.write(encodeMessage(message));
    });
    return {
      queued: () => waitFor(() => replies.find(message => message.type === "queued")),
      granted: () => waitFor(() => replies.find(message => message.type === "granted")),
      release: () => socket.write(encodeMessage({ type: "release" })),
    };
  }

  /** Prepares a fake job that records its group ID before sleeping. */
  function fakeJob(stubborn = false) {
    const pidFile = join(home, "job.pid");
    const script = stubborn
      ? `/bin/sh -c 'trap "" TERM; printf "%s\\n" "$$" > "$1.ready"; exec /bin/sleep 45' heavy-child "$1" &
         printf "%s\\n" "$$" > "$1"; exec /bin/sleep 45`
      : 'printf "%s\\n" "$$" > "$1"; exec /bin/sleep 45';
    const args = [
      clientFile, "run", "--cpu", "16", "--", "/bin/sh", "-c", script, "heavy-test", pidFile,
    ];
    stopJobs.push(() => {
      if (!existsSync(pidFile)) return;
      const pid = Number(readFileSync(pidFile, "utf8"));
      if (pid > 1 && groupExists(pid)) process.kill(-pid, "SIGKILL");
    });
    return {
      args,
      started: () => waitFor(() => {
        if (stubborn && !existsSync(pidFile + ".ready")) return;
        return Number(existsSync(pidFile) && readFileSync(pidFile, "utf8")) || undefined;
      }),
    };
  }

  return {
    node, broker, peer, fakeJob, tryStatus, status: () => waitFor(tryStatus), path, log, pressureLevel, pressureReads,
    configFile: join(config, "config.json"),
  };
}

/** Checks the job's process group independently of the wrapper. */
function groupExists(pid: number): boolean {
  try {
    process.kill(-pid, 0);
    return true;
  } catch (error) {
    assert.equal((error as NodeJS.ErrnoException).code, "ESRCH");
    return false;
  }
}

test("grants two 8-unit requests and starts the third when one ends", async t => {
  const f = fixture(t);
  await f.broker();
  const first = f.peer("first", 8);
  await first.granted();
  await f.peer("second", 8).granted();
  const third = f.peer("third", 8);
  assert.equal((await third.queued()).ahead, 2);
  first.release();
  await third.granted();
  assert.deepEqual((await f.status()).running.map(job => job.session), ["second", "third"]);
});

test("grants each 12-unit request whole", async t => {
  const f = fixture(t);
  await f.broker();
  const first = f.peer("first", 12);
  await first.granted();
  const second = f.peer("second", 12);
  assert.equal((await second.queued()).used, 12);
  assert.deepEqual((await f.status()).running.map(job => job.amount), [12]);
  first.release();
  await second.granted();
  assert.deepEqual((await f.status()).running.map(job => job.session), ["second"]);
});

test("doesn't backfill around the first eligible request", async t => {
  const f = fixture(t);
  await f.broker();
  const running = f.peer("running", 8);
  await running.granted();
  const full = f.peer("full", 16);
  await full.queued();
  const small = f.peer("small", 8);
  await small.queued();
  running.release();
  await full.granted();
  assert.deepEqual((await f.status()).waiting.map(job => job.session), ["small"]);
  full.release();
  await small.granted();
});

test("skips a queued session that already holds a grant", async t => {
  const f = fixture(t);
  await f.broker();
  const first = f.peer("same", 8);
  await first.granted();
  const second = f.peer("same", 8);
  await second.queued();
  await f.peer("other", 8).granted();
  assert.deepEqual((await f.status()).waiting.map(job => job.session), ["same"]);
  first.release();
  await second.granted();
});

test("runs one screen step at a time without holding up CPU jobs", async t => {
  const f = fixture(t);
  await f.broker();
  const first = f.peer("first", 1, { budget: "screen" });
  await first.granted();
  const second = f.peer("second", 1, { budget: "screen" });
  assert.equal((await second.queued()).total, 1);
  await f.peer("build", 16).granted();
  first.release();
  await second.granted();
});

test("applies config.json edits without a broker restart", async t => {
  const f = fixture(t);
  await f.broker();
  writeFileSync(f.configFile, JSON.stringify({ cpu: 4, memoryPressureHold: false }));
  assert.equal((await f.peer("large", 40).granted()).amount, 4);
  assert.deepEqual((await f.status()).budgets.find(budget => budget.budget === "cpu"), { budget: "cpu", total: 4, used: 4 });
});

test("caps a 40-unit request at the 16-unit budget", async t => {
  const f = fixture(t);
  await f.broker();
  const large = f.peer("large", 40);
  assert.equal((await large.granted()).amount, 16);
  const small = f.peer("small", 1);
  await small.queued();
  assert.deepEqual((await f.status()).running.map(job => job.amount), [16]);
  large.release();
  await small.granted();
});

test("priority lets one user run pass the line without interrupting a running job", async t => {
  const f = fixture(t);
  await f.broker();
  const running = f.peer("running", 16);
  await running.granted();
  const first = f.peer("first", 16);
  await first.queued();
  const user = f.peer("user", 8, { priority: "user" });
  await user.queued();
  const otherUser = f.peer("other-user", 8, { priority: "user" });
  await otherUser.queued();
  const status = await f.status();
  assert.deepEqual(status.running.map(job => job.session), ["running"]);
  assert.deepEqual(status.waiting.map(job => job.session), ["user", "first", "other-user"]);
  running.release();
  await user.granted();
  assert.deepEqual((await f.status()).running.map(job => job.session), ["user"]);
  user.release();
  await first.granted();
  first.release();
  await otherUser.granted();
});

test("warn and critical pressure hold new acquires, with reclaim and release still available", { timeout: 14_000 }, async t => {
  const f = fixture(t, { memoryPressureHold: true });
  writeFileSync(f.pressureLevel, "2\n");
  await f.broker();
  const pending = f.peer("pending", 16);
  await pending.queued();
  const reclaimed = f.peer("reclaimed", 8, { grantId: "old-grant" });
  await reclaimed.granted();
  reclaimed.release();
  await waitFor(async () => (await f.status()).running.length === 0 || undefined);
  await waitFor(() => readFileSync(f.pressureReads, "utf8").length === 1 || undefined);
  assert.deepEqual((await f.status()).waiting.map(job => job.session), ["pending"]);
  writeFileSync(f.pressureLevel, "4\n");
  await waitFor(() => readFileSync(f.pressureReads, "utf8").length === 2 || undefined, 6_000);
  assert.equal((await f.status()).waiting.length, 1);
  writeFileSync(f.pressureLevel, "1\n");
  await waitFor(async () => (await f.status()).running[0], 6_000);
  await pending.granted();
  assert.equal(readFileSync(f.pressureReads, "utf8").length, 3);
});

test("frees the grant when a client is killed", async t => {
  const f = fixture(t);
  await f.broker();
  const holder = f.node(["--input-type=module", "-e", `
    import { createConnection } from "node:net";
    const socket = createConnection(process.env.HEAVY_SOCKET);
    socket.on("connect", () => socket.write(JSON.stringify({
      type: "acquire", budget: "cpu", amount: 16, session: "holder",
      label: "sleep", cwd: process.cwd(), cmd: "sleep", pid: process.pid,
    }) + "\\n"));
    socket.on("data", () => console.log("granted"));
  `]);
  await waitFor(() => holder.stdout().includes("granted") || undefined);
  const next = f.peer("next", 16);
  await next.queued();
  holder.proc.kill("SIGKILL");
  assert.equal((await holder.done).signal, "SIGKILL");
  await next.granted();
});

test("stops the job and frees its grant when the owner exits", { timeout: 20_000 }, async t => {
  const f = fixture(t);
  await f.broker();
  const job = f.fakeJob(true);
  const owner = f.node(["--input-type=module", "-e", `
    import { spawn } from "node:child_process";
    process.title = "claude-test";
    spawn(process.execPath, process.argv.slice(1), { stdio: "inherit" });
  `, ...job.args]);
  const pid = await job.started();
  const next = f.peer("next", 16);
  await next.queued();
  owner.proc.kill("SIGKILL");
  const deadline = Date.now() + 15_000;
  await waitFor(() => owner.stderr().includes("stopped the job because its caller exited") || undefined, 7_000);
  assert.ok(groupExists(pid));
  assert.deepEqual((await f.status()).waiting.map(job => job.session), ["next"]);
  await waitFor(() => !groupExists(pid) || undefined, deadline - Date.now());
  await next.granted();
  await owner.done;
});

test("reclaims a running grant after restarting the broker", async t => {
  const f = fixture(t);
  const original = await f.broker();
  const job = f.fakeJob();
  const wrapper = f.node(job.args);
  const pid = await job.started();
  const prior = (await f.status()).running[0];
  assert.equal(prior.session, "test-session");
  original.proc.kill("SIGKILL");
  await original.done;
  await f.broker();
  const running = await waitFor(async () => (await f.status()).running[0]);
  assert.equal(running.pid, prior.pid);
  assert.equal(running.cmd, prior.cmd);
  assert.equal(running.amount, 16);
  assert.ok(groupExists(pid));
  const status = f.node([clientFile, "status"]);
  assert.equal((await status.done).code, 0);
  assert.match(status.stdout(), /cpu 16\/16/);
  assert.match(status.stdout(), /test-session/);
  wrapper.proc.kill("SIGTERM");
  assert.equal((await wrapper.done).code, 143);
  assert.ok(!groupExists(pid));
  const record: JobRecord = JSON.parse(readFileSync(f.log, "utf8"));
  assert.equal(record.budget, "cpu");
  assert.equal(record.amount, 16);
  assert.equal(record.session, "test-session");
  assert.equal(record.cwd, prior.cwd);
  assert.equal(record.cmd, prior.cmd);
  assert.ok(record.queuedAt <= record.startedAt && record.startedAt <= record.endedAt);
  assert.equal(record.startedAt, prior.since);
  assert.equal(record.exitStatus, 143);
  assert.equal(record.stopReason, "its caller received SIGTERM");
});

test("stats reports per-budget percentiles and stop reasons for the selected window", async t => {
  const f = fixture(t);
  const now = Date.now();
  mkdirSync(dirname(f.log), { recursive: true });
  const records = [
    { budget: "cpu", queuedAt: now - 4_000, startedAt: now - 3_000, endedAt: now - 1_000 },
    { budget: "cpu", queuedAt: now - 8_000, startedAt: now - 5_000, endedAt: now - 1_000, stopReason: "timed out" },
    { budget: "screen", queuedAt: now - 9_000, startedAt: now - 4_000, endedAt: now - 1_000 },
    { budget: "cpu", queuedAt: 0, startedAt: 1, endedAt: 2, stopReason: "old job" },
  ];
  writeFileSync(f.log, records.map(entry => JSON.stringify(entry)).join("\n") + "\n{");
  const stats = f.node([clientFile, "stats", "--since", "1h"]);
  assert.equal((await stats.done).code, 0, stats.stderr());
  assert.match(stats.stdout(), /cpu \(2 jobs\): wait median 2\.00s, p90 3\.00s \| run median 3\.00s, p90 4\.00s/);
  assert.match(stats.stdout(), /1 × timed out/);
  assert.match(stats.stdout(), /screen \(1 job\): wait median 5\.00s, p90 5\.00s/);
  assert.doesNotMatch(stats.stdout(), /old job/);
});

test("runs directly with a note when the broker is unavailable", async t => {
  const f = fixture(t);
  const wrapper = f.node([clientFile, "run", "--", "/bin/sh", "-c", "printf ran; exit 7"]);
  assert.equal((await wrapper.done).code, 7);
  assert.equal(wrapper.stdout(), "ran");
  assert.equal(wrapper.stderr(), `heavy: the queue isn't running (no broker at ${f.path}); running without it\n`);
});

test("preserves light shim calls and matches CPU shares to parallelism flags", () => {
  assert.deepEqual(planCommand("heavy", ["run", "--priority", "user", "--cpu", "4", "--", "sleep", "1"], 16), {
    kind: "queue", budget: "cpu", command: ["sleep", "1"], amount: 4, minutes: 60, priority: "user",
  });
  assert.deepEqual(planCommand("heavy", ["run", "--screen", "--", "open", "-a", "TextEdit"], 16), {
    kind: "queue", budget: "screen", command: ["open", "-a", "TextEdit"], amount: 1, minutes: 15, priority: undefined,
  });
  assert.deepEqual(planCommand("heavy", ["run", "--screen", "--cpu", "4", "--", "sleep", "1"], 16), { kind: "usage" });
  assert.deepEqual(planCommand("xcodebuild", ["-version"], 16), {
    kind: "direct", command: ["xcodebuild", "-version"],
  });
  assert.deepEqual(planCommand("swift", ["package", "resolve"], 16), {
    kind: "direct", command: ["swift", "package", "resolve"],
  });
  assert.deepEqual(planCommand("xcodebuild", ["test"], 16), {
    kind: "queue", budget: "cpu", command: ["xcodebuild", "test", "-jobs", "4"], amount: 4, minutes: 180,
  });
  assert.deepEqual(planCommand("swift", ["build", "-j", "2"], 16), {
    kind: "queue", budget: "cpu", command: ["swift", "build", "-j", "2"], amount: 2, minutes: 60,
  });
});
