import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { encodeMessage, parseClientMessage, readMessages } from "../src/protocol.ts";
import type { ClientMsg } from "../src/protocol.ts";

const plugins = fileURLToPath(new URL("../python/", import.meta.url));

test("pytest waits on the fake broker, applies the granted worker count and releases on unconfigure", { timeout: 6_000 }, async t => {
  const home = mkdtempSync("/tmp/hvy-py-");
  const path = join(home, "broker.sock");
  const events: (ClientMsg | undefined)[] = [];
  const { promise: request, resolve: received } = Promise.withResolvers<void>();
  const { promise: released, resolve: finished } = Promise.withResolvers<void>();
  const server = createServer(socket => {
    socket.on("error", () => socket.destroy());
    readMessages(socket, value => {
      const message = parseClientMessage(value);
      events.push(message);
      if (message?.type === "release") {
        socket.end();
        if (events.length === 4) finished();
      }
      if (message?.type !== "acquire") return;
      socket.write(encodeMessage({ type: "queued", ticket: "test", ahead: 1, used: 16, total: 16 }));
      received();
      setTimeout(() => {
        if (!socket.destroyed) socket.write(encodeMessage({ type: "granted", grantId: "test", amount: 2, queuedAt: 0, startedAt: 0 }));
      }, 50);
    });
  });
  t.after(() => {
    server.close();
    rmSync(home, { recursive: true, force: true });
  });
  await new Promise<void>((resolve, reject) => server.once("error", reject).listen(path, resolve));
  const child = spawn("python3", ["-B", "-c", `
import os
from types import SimpleNamespace
from pytest_heavy import pytest_configure, pytest_sessionfinish, pytest_unconfigure

config = SimpleNamespace(option=SimpleNamespace(numprocesses=6, tx=["popen"] * 6))
pytest_configure(config)
assert config.option.numprocesses == 2 and len(config.option.tx) == 2
assert config._heavy_lease.fileno() >= 0
print("ready", flush=True)
input()
pytest_sessionfinish(SimpleNamespace(config=config), 1)
pytest_unconfigure(config)

serial = SimpleNamespace(option=SimpleNamespace())
pytest_configure(serial)
assert serial._heavy_lease.fileno() >= 0 and not vars(serial.option)
pytest_unconfigure(serial)

worker = SimpleNamespace(option=SimpleNamespace(), workerinput={})
pytest_configure(worker)
assert not hasattr(worker, "_heavy_lease")

os.environ["HEAVY_SOCKET"] += ".absent"
config.option.numprocesses = 6
pytest_configure(config)
assert config.option.numprocesses == 6 and not hasattr(config, "_heavy_lease")
`], { env: {
    ...process.env, HOME: home, HEAVY_SOCKET: path, HEAVY_OFF: undefined, HEAVY_JOB: undefined, PYTHONPATH: plugins,
  }, stdio: ["pipe", "pipe", "pipe"] });
  let stderr = "";
  child.stderr.setEncoding("utf8").on("data", text => { stderr += text; });
  const done = new Promise<number | null>((resolve, reject) => {
    child.once("error", reject);
    child.once("close", resolve);
  });
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await done;
  });
  const ready = new Promise<void>(resolve => child.stdout.once("data", () => resolve()));
  await Promise.race([Promise.all([request, ready]), done]);
  assert.equal(child.exitCode, null, stderr);
  assert.equal(events.length, 1);
  assert.ok(events[0]?.type === "acquire");
  assert.equal(events[0].amount, 6);
  child.stdin.end("\n");
  assert.equal(await done, 0, stderr);
  await released;
  assert.equal(events.length, 4);
  assert.ok(events[2]?.type === "acquire");
  assert.equal(events[2].amount, 1);
  assert.deepEqual(events[1], { type: "release", exitStatus: 1, stopReason: undefined });
  assert.deepEqual(events[3], { type: "release", exitStatus: undefined, stopReason: undefined });
});
