import type { Socket } from "node:net";

/** Identifies the agent session that owns a request. */
export type Session = string;

/** Names each resource with an independent queue. `screen` has one unit: the host's display, input and clipboard. */
export const budgetNames = ["cpu", "screen"] as const;
export type Budget = (typeof budgetNames)[number];

/** Identifies a known budget name in a request or a log line. */
export function isBudget(value: unknown): value is Budget {
  return budgetNames.some(budget => budget === value);
}

/** Describes the resource and the command that needs it. */
export type JobRequest = {
  budget: Budget;
  amount: number;
  session: Session;
  label: string;
  cwd: string;
  cmd: string;
  pid: number;
};

/** Preserves the original queue and start times across a broker restart. */
export type JobTiming = { queuedAt: number; startedAt: number };

/** Carries the result reported by a client when it releases its lease. */
export type JobRelease = { type: "release"; exitStatus?: number; stopReason?: string };

/** Records a finished lease in the broker's JSONL log. */
export type JobRecord = JobTiming & Pick<JobRequest, "budget" | "amount" | "session" | "cwd" | "cmd"> & {
  endedAt: number;
  exitStatus: number | null;
  stopReason: string | null;
};

/** Requests a lease or status, or ends the connection's lease. */
export type ClientMsg =
  | ({ type: "acquire"; priority?: "user" } & JobRequest)
  | ({ type: "reclaim"; grantId: string; timing?: JobTiming } & JobRequest)
  | JobRelease
  | { type: "status" };

/** Reports the current use and capacity of a budget. */
export type BudgetView = { budget: Budget; used: number; total: number };

/** Reports a running or waiting job and when it entered that state. */
export type JobView = JobRequest & { since: number };

/** Reports a request's progress or returns a snapshot of the queues. */
export type BrokerMsg =
  | { type: "queued"; ticket: string; ahead: number; used: number; total: number }
  | ({ type: "granted"; grantId: string; amount: number } & JobTiming)
  | { type: "status"; budgets: BudgetView[]; running: JobView[]; waiting: JobView[] }
  | { type: "error"; message: string };

/** Encodes one newline-delimited message. */
export function encodeMessage(message: ClientMsg | BrokerMsg): string {
  return JSON.stringify(message) + "\n";
}

/** Reads complete messages. A malformed line is delivered as undefined. */
export function readMessages(socket: Socket, receive: (message: unknown) => void): void {
  let pending = "";
  socket.setEncoding("utf8");
  socket.on("data", (chunk: string) => {
    const lines = (pending + chunk).split("\n");
    pending = lines.pop() ?? "";
    for (const line of lines) {
      let message: unknown;
      try {
        message = JSON.parse(line);
      } catch {
        // Leave the message undefined so the receiver can handle it.
      }
      receive(message);
    }
  });
}

/** Validates incoming requests before the broker uses them for accounting. */
export function parseClientMessage(value: unknown): ClientMsg | undefined {
  if (typeof value !== "object" || value === null || !("type" in value)) return;
  if (value.type === "status") return { type: "status" };
  if (value.type === "release") {
    const { exitStatus, stopReason } = value as Record<string, unknown>;
    if (exitStatus !== undefined && (typeof exitStatus !== "number" || !Number.isSafeInteger(exitStatus) || exitStatus < 0)) return;
    if (stopReason !== undefined && typeof stopReason !== "string") return;
    return { type: "release", exitStatus, stopReason };
  }
  if (value.type !== "acquire" && value.type !== "reclaim") return;
  if (
    !("budget" in value) || !isBudget(value.budget) ||
    !("amount" in value) || typeof value.amount !== "number" ||
    !Number.isSafeInteger(value.amount) || value.amount < 1 ||
    !("session" in value) || typeof value.session !== "string" || !value.session ||
    !("label" in value) || typeof value.label !== "string" ||
    !("cwd" in value) || typeof value.cwd !== "string" ||
    !("cmd" in value) || typeof value.cmd !== "string" ||
    !("pid" in value) || typeof value.pid !== "number" ||
    !Number.isSafeInteger(value.pid) || value.pid < 1
  ) return;

  const { budget, amount, session, label, cwd, cmd, pid } = value;
  const request: JobRequest = { budget, amount, session, label, cwd, cmd, pid };
  if (value.type === "acquire") {
    const priority = "priority" in value ? value.priority : undefined;
    if (priority === undefined || priority === "user") return { type: "acquire", ...request, priority };
    return;
  }
  if ("grantId" in value && typeof value.grantId === "string" && value.grantId) {
    const timing = "timing" in value ? value.timing : undefined;
    if (timing === undefined || isJobTiming(timing)) return { type: "reclaim", grantId: value.grantId, ...request, timing };
  }
}

/** Validates timestamps received during a reclaim or read from the job log. */
export function isJobTiming(value: unknown): value is JobTiming {
  return typeof value === "object" && value !== null &&
    "queuedAt" in value && typeof value.queuedAt === "number" && Number.isSafeInteger(value.queuedAt) && value.queuedAt >= 0 &&
    "startedAt" in value && typeof value.startedAt === "number" && Number.isSafeInteger(value.startedAt) && value.startedAt >= value.queuedAt;
}
