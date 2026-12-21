import { createMemoryRuntimeJournal, RuntimeSpawnDeclinedError } from "../src";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { join } from "node:path";
import {
  createRuntime,
  type CheckpointDriver,
  type Runtime,
  type RuntimeOptions,
  type RuntimeProcess,
} from "../src";
import {
  clearRuntimeHealthLog,
  createRuntimeHealthChecks,
  type RuntimeHealthCheckName,
  type RuntimeHealthOptions,
} from "../src/health";
import { recordTenantStart } from "../src/healthLog";

const fixturesRoot = join(import.meta.dir, "fixtures");
const runtimes: Runtime[] = [];
let nextPid = 7_000;

beforeEach(() => clearRuntimeHealthLog());
afterEach(async () => {
  await Promise.allSettled(runtimes.splice(0).map((entry) => entry.dispose()));
  clearRuntimeHealthLog();
});

/** A fake tenant process; `crash` and `exit` end it from outside. */
const fakeProcess = (options: { ignoresKill?: boolean } = {}) => {
  const { promise: exited, resolve } = Promise.withResolvers<number | null>();
  const handle: RuntimeProcess = {
    exited,
    kill: () => {
      if (!options.ignoresKill) resolve(0);
    },
    pid: nextPid++,
    port: 40_000 + (nextPid % 1_000),
  };
  return { crash: () => resolve(1), exit: () => resolve(0), handle };
};

const start = (options: Partial<RuntimeOptions> = {}) => {
  const runtime = createRuntime({
    journal: createMemoryRuntimeJournal(),
    readiness: async () => true,
    source: { kind: "directory", root: fixturesRoot },
    spawn: async () => fakeProcess().handle,
    ...options,
  });
  runtimes.push(runtime);
  return runtime;
};

const run = async (
  name: RuntimeHealthCheckName,
  options: RuntimeHealthOptions = {},
) => {
  const check = createRuntimeHealthChecks({ graceMs: 0, ...options }).find(
    (entry) => entry.name === name,
  );
  if (!check) throw new Error(`no check ${name}`);
  return check.check();
};

const settle = () => Bun.sleep(5);

describe("runtime health", () => {
  test("quiet is never broken: with no tenant started, every check passes", async () => {
    const checks = createRuntimeHealthChecks({ graceMs: 0 });
    expect(checks).toHaveLength(8);
    for (const check of checks) {
      const result = await check.check();
      expect([check.name, result.status]).toEqual([check.name, "pass"]);
      expect(check.describe?.source).toBe("@absolutejs/runtime");
    }
  });

  test("a tenant that starts and stops is recorded as working", async () => {
    const runtime = start();
    await runtime.ensure("alpha");
    await runtime.kill("alpha");
    const starts = await run("runtime_starts");
    expect(starts.status).toBe("pass");
    expect(starts.observed?.started).toBe(1);
    expect((await run("runtime_stops")).status).toBe("pass");
  });

  test("a tenant killed for not getting ready is reported as a readiness timeout, not a crash", async () => {
    const runtime = start({
      readiness: async () => {
        throw new Error("readiness check timed out");
      },
    });
    await runtime.ensure("slow").catch(() => undefined);
    await settle();
    const exits = runtime.metrics().totalExits;
    expect(exits["readiness-timeout"]).toBe(1);
    expect(exits.crashed).toBe(0);
    const result = await run("runtime_starts");
    expect(result.status).toBe("warn");
    expect(result.message).toBe(
      "1 tenant can't start in the last 15 min: the app doesn't answer its readiness check in time",
    );
    expect((await run("runtime_crashes")).status).toBe("pass");
  });

  test("one broken tenant warns; tenants failing in a row with none starting fails", async () => {
    let healthy = true;
    const runtime = start({
      readiness: async ({ key }) => {
        if (!healthy || key === "broken") throw new Error("not ready");
        return true;
      },
    });
    await runtime.ensure("broken").catch(() => undefined);
    await runtime.ensure("fine");
    expect((await run("runtime_starts")).status).toBe("warn");
    healthy = false;
    for (const key of ["a", "b", "c"])
      await runtime.ensure(key).catch(() => undefined);
    const result = await run("runtime_starts");
    expect(result.status).toBe("fail");
    expect(result.message).toContain("can't start, and none started since");
  });

  test("starts within one millisecond are still told apart", () => {
    const at = Date.now();
    recordTenantStart("broken", { kind: "readiness", ok: false }, at);
    recordTenantStart("fine", { ok: true }, at);
    for (const key of ["a", "b", "c"])
      recordTenantStart(key, { kind: "readiness", ok: false }, at);
    return run("runtime_starts").then((result) => {
      expect(result.status).toBe("fail");
      expect(result.message).toBe(
        "3 tenants in a row can't start, and none started since: the app doesn't answer its readiness check in time",
      );
    });
  });

  test("a spawner whose command is missing fails at once", async () => {
    const runtime = start({
      spawn: async () => {
        throw Object.assign(new RuntimeSpawnDeclinedError("spawn bun ENOENT"), {
          code: "ENOENT",
        });
      },
    });
    await runtime.ensure("alpha").catch(() => undefined);
    const result = await run("runtime_starts");
    expect(result.status).toBe("fail");
    expect(result.message).toBe(
      "Starting a tenant's process failed: the command or the tenant's directory isn't found",
    );
  });

  test("a tenant crashing while serving warns, and is not a failed start", async () => {
    const processes = [fakeProcess(), fakeProcess()];
    let index = 0;
    const runtime = start({ spawn: async () => processes[index++]!.handle });
    await runtime.ensure("alpha");
    await runtime.ensure("beta");
    processes[0]!.crash();
    await settle();
    const result = await run("runtime_crashes");
    expect(result.status).toBe("warn");
    expect(result.message).toBe(
      "1 tenant's app crashed while serving in the last 15 min",
    );
    expect((await run("runtime_starts")).status).toBe("pass");
  });

  test("a process that ignores its stop signal fails the stops check", async () => {
    const stubborn = fakeProcess({ ignoresKill: true });
    const runtime = start({ spawn: async () => stubborn.handle });
    await runtime.ensure("alpha");
    void runtime.kill("alpha");
    await settle();
    expect((await run("runtime_stops")).status).toBe("pass");
    const later = Date.now() + 31_000;
    const result = await run("runtime_stops", { now: () => later });
    expect(result.status).toBe("fail");
    expect(result.observed?.stuck).toBe(1);
    stubborn.exit();
    await settle();
    expect((await run("runtime_stops", { now: () => later })).status).toBe(
      "pass",
    );
  });

  test("a tenant the runtime gave up on warns until it is cleared or disposed", async () => {
    const runtime = start({
      backoff: { baseMs: 1, maxFailures: 1 },
      readiness: async () => {
        throw new Error("not ready");
      },
    });
    await runtime.ensure("alpha").catch(() => undefined);
    const result = await run("runtime_backoff");
    expect(result.status).toBe("warn");
    expect(result.observed).toEqual({ backoff: 1, gaveUp: 1 });
    runtime.clearBackoff("alpha");
    expect((await run("runtime_backoff")).status).toBe("pass");
  });

  test("starting while every slot is taken warns", async () => {
    const runtime = start({ maxConcurrent: 1, approveEviction: () => true });
    for (const key of ["a", "b", "c", "d", "e", "f"]) await runtime.ensure(key);
    const result = await run("runtime_capacity");
    expect(result.status).toBe("warn");
    expect(result.message).toContain("Every slot was taken for 5 of 6 starts");
  });

  test("a throwing hook warns and never breaks the runtime", async () => {
    const runtime = start({
      onTransition: () => {
        throw new Error("metrics sink down");
      },
    });
    await runtime.ensure("alpha");
    const result = await run("runtime_hooks");
    expect(result.status).toBe("warn");
    expect(result.observed?.failing).toEqual(["onTransition"]);
  });

  test("a restored tenant whose port was forgotten is recorded", async () => {
    const driver: CheckpointDriver = {
      checkpoint: async () => true,
      drop: async () => {},
      has: async () => true,
      restore: async () => ({ ...fakeProcess().handle, port: undefined }),
    };
    const runtime = start({ checkpoint: { driver } });
    await expect(runtime.ensure("alpha")).rejects.toThrow();
    runtime.reconcile({
      ...runtime.outstanding()[0]!,
      reviewer: "test",
      reason: "mock stopped",
      confirmedSettled: true,
    });
    const result = await run("runtime_checkpoints");
    expect(result.status).toBe("warn");
    expect(result.message).toContain("port was forgotten");
  });

  test("a checkpoint driver that throws is recorded instead of swallowed", async () => {
    const driver: CheckpointDriver = {
      checkpoint: async () => true,
      drop: async () => {},
      has: async () => {
        throw new Error("connect ECONNREFUSED");
      },
      restore: async () => null,
    };
    const runtime = start({ checkpoint: { driver } });
    await expect(runtime.ensure("alpha")).rejects.toThrow();
    const result = await run("runtime_checkpoints");
    expect(result.status).toBe("warn");
    expect(result.message).toContain("it can't be reached");
  });

  test("checks can be left out and described differently", () => {
    const checks = createRuntimeHealthChecks({
      describe: { runtime_starts: { audience: "public", title: "Sites" } },
      exclude: ["runtime_capacity"],
      group: "Hosting",
    });
    expect(checks.map((check) => check.name)).not.toContain("runtime_capacity");
    expect(
      checks.find((check) => check.name === "runtime_starts")?.describe,
    ).toMatchObject({ audience: "public", group: "Hosting", title: "Sites" });
  });
});
