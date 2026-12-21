import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import {
  createRuntime,
  createSqliteRuntimeJournal,
  createMemoryRuntimeJournal,
  RuntimeReviewRequiredError,
  RuntimeCapacityError,
  type RuntimeOptions,
  type RuntimeProcess,
  type Runtime,
} from "../src";
let pid = 500;
function handle(slow = false) {
  const exit = Promise.withResolvers<number>(),
    stop = Promise.withResolvers<void>();
  return {
    exit,
    stop,
    process: {
      pid: ++pid,
      port: 9001,
      exited: exit.promise,
      kill: () => {
        stop.resolve();
        if (!slow) exit.resolve(0);
      },
    },
  };
}
const make = (extra: Partial<RuntimeOptions> = {}) =>
  createRuntime({
    journal: createMemoryRuntimeJournal(),
    maxConcurrent: 1,
    source: { kind: "directory", root: "." },
    spawn: async () => handle().process,
    readiness: async () => true,
    ...extra,
  });
const review = (runtime: Runtime) => ({
  ...runtime.outstanding()[0]!,
  reviewer: "operator",
  reason: "verified effects settled",
  confirmedSettled: true as const,
});
test("pending slots count, same tenant shares startup, full rejects adoption", async () => {
  const child = handle(),
    start = Promise.withResolvers<RuntimeProcess>();
  let calls = 0;
  const r = make({
    spawn: () => {
      calls++;
      return start.promise;
    },
  });
  const a = r.ensure("a"),
    b = r.ensure("a");
  await expect(r.ensure("b")).rejects.toBeInstanceOf(RuntimeCapacityError);
  await expect(r.adopt("c", handle().process)).rejects.toBeInstanceOf(
    RuntimeCapacityError,
  );
  start.resolve(child.process);
  expect(await a).toEqual(await b);
  expect(calls).toBe(1);
  await r.dispose();
});
test("LRU needs fresh approval and confirmed exit", async () => {
  const child = handle(true),
    approval = Promise.withResolvers<boolean>(),
    entered = Promise.withResolvers<void>();
  let starts = 0;
  const r = make({
    approveEviction: () => {
      entered.resolve();
      return approval.promise;
    },
    spawn: async () => {
      starts++;
      return handle().process;
    },
  });
  await r.adopt("a", child.process);
  const attempt = r.ensure("b");
  await entered.promise;
  r.touch("a");
  approval.resolve(true);
  await expect(attempt).rejects.toThrow();
  const next = r.ensure("b");
  await child.stop.promise;
  expect(starts).toBe(0);
  await expect(r.ensure("c")).rejects.toThrow();
  child.exit.resolve(0);
  await next;
  expect(starts).toBe(1);
  await r.dispose();
});
test("disposal waits for late spawn and never returns it", async () => {
  const gate = Promise.withResolvers<RuntimeProcess>(),
    entered = Promise.withResolvers<void>(),
    child = handle(true);
  const r = make({
    spawn: () => {
      entered.resolve();
      return gate.promise;
    },
  });
  const start = r.ensure("a");
  await entered.promise;
  let done = false;
  const dispose = r.dispose().then(() => {
    done = true;
  });
  gate.resolve(child.process);
  await child.stop.promise;
  expect(done).toBe(false);
  child.exit.resolve(0);
  await expect(start).rejects.toThrow();
  await dispose;
  expect(r.stats().total).toBe(0);
});
test("false readiness is failure, never frees slot before exit", async () => {
  const child = handle(true);
  const r = make({
    spawn: async () => child.process,
    readiness: async () => false,
  });
  const start = r.ensure("a");
  await child.stop.promise;
  await expect(r.ensure("b")).rejects.toThrow();
  child.exit.resolve(0);
  await expect(start).rejects.toThrow("readiness declined");
  await r.dispose();
});
test("late restore is stopped and requires review even after cleanup", async () => {
  let calls = 0;
  const child = handle(true),
    late = Promise.withResolvers<RuntimeProcess>();
  const r = make({
    spawn: async () => {
      calls++;
      return handle().process;
    },
    checkpoint: {
      restoreTimeoutMs: 15,
      driver: {
        has: async () => true,
        restore: () => late.promise,
        checkpoint: async () => false,
        drop: async () => {},
      },
    },
  });
  await expect(r.ensure("a")).rejects.toBeInstanceOf(
    RuntimeReviewRequiredError,
  );
  await expect(r.restart("a")).rejects.toThrow();
  expect(() => r.reconcile(review(r))).toThrow();
  late.resolve(child.process);
  await child.stop.promise;
  expect(() => r.reconcile(review(r))).toThrow();
  child.exit.resolve(0);
  await Bun.sleep(2);
  await expect(r.ensure("b")).rejects.toThrow();
  expect(calls).toBe(0);
  r.reconcile(review(r));
  await r.dispose();
});
test("SQLite startup recovery blocks new starts and fences stale reviews and exits", async () => {
  const dir = mkdtempSync(tmpdir() + "/runtime-");
  const path = dir + "/intents.db";
  const a = new Database(path),
    b = new Database(path);
  try {
    const first = createSqliteRuntimeJournal(a, "fleet"),
      second = createSqliteRuntimeJournal(b, "fleet");
    const old = make({ journal: first }),
      child = handle();
    await old.adopt("a", child.process);
    const current = make({ journal: second, maxConcurrent: 2 });
    await expect(current.ensure("b")).rejects.toThrow("Reconcile");
    const approval = review(current);
    expect(() => current.reconcile({ ...approval, reason: "" })).toThrow();
    current.reconcile(approval, child.process);
    expect(second.review(approval)).toBe(false);
    expect(first.finish(approval)).toBe(false);
    expect((await current.ensure("a")).pid).toBe(child.process.pid);
    expect(createSqliteRuntimeJournal(a, "other").list()).toHaveLength(0);
    await current.dispose();
    expect(first.list()).toHaveLength(0);
  } finally {
    a.close();
    b.close();
    rmSync(dir, { recursive: true });
  }
});
test("ambiguous custom spawn persists across restart", async () => {
  const journal = createMemoryRuntimeJournal();
  const r = make({
    journal,
    spawn: async () => {
      throw Error("lost response");
    },
  });
  await expect(r.ensure("a")).rejects.toBeInstanceOf(
    RuntimeReviewRequiredError,
  );
  await expect(r.dispose()).rejects.toThrow();
  const next = make({ journal });
  expect(next.outstanding()).toEqual(r.outstanding());
  next.reconcile(review(next));
  await next.ensure("a");
  await next.dispose();
});
test("invalid timing, capacity and missing journals fail at construction", () => {
  for (const maxConcurrent of [0, -1, 1.5, Infinity, NaN])
    expect(() => make({ maxConcurrent })).toThrow();
  expect(() => make({ journal: undefined })).toThrow();
});
