// What the runtime saw while it ran, for the checks in
// `@absolutejs/runtime/health`: tenants starting and crashing, processes
// being stopped, checkpoints, evictions, shutdowns and the app's own hooks.
//
// The log is per process and lives on `globalThis` under a registered symbol,
// so every bundled entry point shares one log. Tenant keys are kept only to
// tell tenants apart, as numbers; no check ever reports one. Log lines,
// environment and URLs are never kept.

export type RuntimeHealthSeries =
  | "capacity"
  | "checkpoints"
  | "hooks"
  | "shutdown"
  | "spawner"
  | "stops";

/** A failure's meaning. A spawner that can't find its command, a full disk
 *  and a read-only directory last until something changes. */
export type RuntimeFailureKind =
  | "busy"
  | "crashed"
  | "down"
  | "error"
  | "exited"
  | "full"
  | "lost"
  | "missing"
  | "port"
  | "readiness"
  | "readonly"
  | "timeout";

export type RuntimeHealthEvent = {
  at: number;
  key: string;
  kind: RuntimeFailureKind | "success";
  ok: boolean;
};

export type RuntimeHealthCounts = { failed: number; ok: number };

/** How a tenant's latest start went, and when its process last crashed. */
export type RuntimeTenantRecord = {
  crashes: number[];
  /* `order` counts starts across tenants: several can finish within one
   * millisecond, so the clock can't say which came last. */
  lastStart?: {
    at: number;
    kind?: RuntimeFailureKind;
    ok: boolean;
    order: number;
  };
};

export type RuntimeBackoffReport = {
  reviews?: number;
  backoff: number;
  gaveUp: number;
};

type RuntimeHealthLog = {
  counts: Map<string, Map<number, RuntimeHealthCounts>>;
  lastSuccess: Map<string, number>;
  /** Each runtime reports its tenants in backoff while it lives. */
  reporters: Set<() => RuntimeBackoffReport>;
  series: Map<RuntimeHealthSeries, RuntimeHealthEvent[]>;
  tenantIds: Map<string, number>;
  tenants: Map<number, RuntimeTenantRecord>;
  idCount: number;
  /** Stops in flight: a process that ignores its signal never finishes. */
  waiting: Map<symbol, number>;
};

const MINUTE = 60_000;
const RETENTION_MS = 60 * MINUTE;
const MAX_EVENTS = 500;
const MAX_KEYS = 10_000;
const MAX_CRASHES = 20;
const SUCCESS_SPACING_MS = 1_000;
const STATE = Symbol.for("@absolutejs/runtime/health-log");

const isLog = (value: unknown): value is RuntimeHealthLog =>
  value instanceof Object &&
  Reflect.get(value, "series") instanceof Map &&
  Reflect.get(value, "tenants") instanceof Map &&
  Reflect.get(value, "reporters") instanceof Set;

const sharedLog = () => {
  const existing: unknown = Reflect.get(globalThis, STATE);
  if (isLog(existing)) return existing;
  const fresh: RuntimeHealthLog = {
    counts: new Map(),
    idCount: 0,
    lastSuccess: new Map(),
    reporters: new Set(),
    series: new Map(),
    tenantIds: new Map(),
    tenants: new Map(),
    waiting: new Map(),
  };
  Reflect.set(globalThis, STATE, fresh);
  return fresh;
};

const log = sharedLog();

/* Tenants come and go, so the oldest are forgotten when there are too many. */
const capped = <Key>(entries: {
  size: number;
  delete: (key: Key) => boolean;
  keys: () => Iterable<Key>;
}) => {
  for (const key of entries.keys()) {
    if (entries.size <= MAX_KEYS) return;
    entries.delete(key);
  }
};

const count = (
  name: string,
  added: Partial<RuntimeHealthCounts>,
  when: number,
) => {
  let minutes = log.counts.get(name);
  if (!minutes) {
    minutes = new Map();
    log.counts.set(name, minutes);
    capped(log.counts);
  }
  const minute = Math.floor(when / MINUTE) * MINUTE;
  let counts = minutes.get(minute);
  if (!counts) {
    counts = { failed: 0, ok: 0 };
    minutes.set(minute, counts);
    for (const at of minutes.keys())
      if (at < when - RETENTION_MS) minutes.delete(at);
  }
  counts.failed += added.failed ?? 0;
  counts.ok += added.ok ?? 0;
};

const append = (series: RuntimeHealthSeries, event: RuntimeHealthEvent) => {
  const events = log.series.get(series) ?? [];
  events.push(event);
  if (events.length >= MAX_EVENTS * 2) events.splice(0, MAX_EVENTS);
  log.series.set(series, events);
};

/** Success events are spaced a second apart, but the first one after a failure
 *  is always kept: "in a row" must mean nothing worked in between. */
export const recordRuntimeSuccess = (
  series: RuntimeHealthSeries,
  key: string,
  when = Date.now(),
) => {
  const name = `${series}:${key}`;
  count(name, { ok: 1 }, when);
  const last = log.lastSuccess.get(name);
  if (last !== undefined && when - last < SUCCESS_SPACING_MS) return;
  log.lastSuccess.set(name, when);
  capped(log.lastSuccess);
  append(series, { at: when, key, kind: "success", ok: true });
};

export const recordRuntimeProblem = (
  series: RuntimeHealthSeries,
  key: string,
  kind: RuntimeFailureKind,
  when = Date.now(),
) => {
  const name = `${series}:${key}`;
  count(name, { failed: 1 }, when);
  log.lastSuccess.delete(name);
  append(series, { at: when, key, kind, ok: false });
};

const read = (value: unknown, name: string): unknown =>
  value instanceof Object ? Reflect.get(value, name) : undefined;

const MAX_CAUSES = 5;
const causesOf = (error: unknown) => {
  const chain: unknown[] = [];
  for (
    let link = error;
    link instanceof Object &&
    chain.length < MAX_CAUSES &&
    !chain.includes(link);
    link = read(link, "cause")
  )
    chain.push(link);
  return chain;
};

const kindOf = (error: unknown): RuntimeFailureKind => {
  const text = ["name", "code", "message"]
    .map((name) => read(error, name))
    .filter((part) => typeof part === "string")
    .join(" ");
  const status = Number(read(error, "status") ?? read(error, "statusCode"));
  if (/ENOENT|not found|No such file/iu.test(text)) return "missing";
  if (/ENOSPC|EDQUOT|disk full/iu.test(text)) return "full";
  if (/EROFS|EACCES|EPERM/u.test(text)) return "readonly";
  if (/EMFILE|ENFILE|EAGAIN|ENOMEM|resource temporarily/iu.test(text))
    return "busy";
  if (status === 429) return "busy";
  if (/TimeoutError|ETIMEDOUT|timed? ?out/iu.test(text)) return "timeout";
  if (
    (status >= 500 && status < 600) ||
    /ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|EPIPE|fetch failed|unable to connect/iu.test(
      text,
    )
  )
    return "down";
  return "error";
};

/** The first cause that says more than "it failed". */
export const runtimeFailureKind = (error: unknown): RuntimeFailureKind =>
  causesOf(error)
    .map(kindOf)
    .find((kind) => kind !== "error") ?? "error";

export const recordRuntimeFailure = (
  series: RuntimeHealthSeries,
  key: string,
  error: unknown,
) => recordRuntimeProblem(series, key, runtimeFailureKind(error));

const tenantRecord = (key: string) => {
  let id = log.tenantIds.get(key);
  if (id === undefined) {
    id = ++log.idCount;
    log.tenantIds.set(key, id);
    capped(log.tenantIds);
  }
  let record = log.tenants.get(id);
  if (!record) {
    record = { crashes: [] };
    log.tenants.set(id, record);
    capped(log.tenants);
  }
  return record;
};

let startCount = 0;

/** A tenant was ready, or its start failed and why. */
export const recordTenantStart = (
  key: string,
  outcome: { kind?: RuntimeFailureKind; ok: boolean },
  when = Date.now(),
) => {
  startCount += 1;
  tenantRecord(key).lastStart = { at: when, ...outcome, order: startCount };
};

/** A tenant's process exited with an error after it was ready. */
export const recordTenantCrash = (key: string, when = Date.now()) => {
  const { crashes } = tenantRecord(key);
  crashes.push(when);
  if (crashes.length > MAX_CRASHES) crashes.shift();
};

/** Every tenant's record, without its key. */
export const runtimeTenants = () => [...log.tenants.values()];

/** A stop starts. Returns the function that marks it finished. */
export const startRuntimeStop = () => {
  const wait = Symbol("stop");
  log.waiting.set(wait, Date.now());
  return () => {
    log.waiting.delete(wait);
  };
};

export const runtimeStopsWaitingSince = () => [...log.waiting.values()];

/** A runtime reports its backoff while it lives. Returns the unregister. */
export const reportRuntimeBackoff = (report: () => RuntimeBackoffReport) => {
  log.reporters.add(report);
  return () => {
    log.reporters.delete(report);
  };
};

export const runtimeBackoff = (): RuntimeBackoffReport => {
  const total = { backoff: 0, gaveUp: 0, reviews: 0 };
  for (const report of log.reporters) {
    try {
      const { backoff, gaveUp, reviews } = report();
      total.reviews += reviews ?? 0;
      total.backoff += backoff;
      total.gaveUp += gaveUp;
    } catch {
      /* a disposed runtime reports nothing */
    }
  }
  return total;
};

/** Call one of the app's own hooks. Its result is returned; a throw is
 *  recorded and passed on, so the caller decides what a failure means. */
export const watchRuntimeHook = <Result>(
  hook: string,
  run: () => Result,
): Result => {
  try {
    const result = run();
    recordRuntimeSuccess("hooks", hook);
    return result;
  } catch (error) {
    recordRuntimeFailure("hooks", hook, error);
    throw error;
  }
};

export const runtimeCounts = (
  series: RuntimeHealthSeries,
  key: string,
  since: number,
) => {
  const total: RuntimeHealthCounts = { failed: 0, ok: 0 };
  for (const [minute, counts] of log.counts.get(`${series}:${key}`) ?? []) {
    if (minute + MINUTE <= since) continue;
    total.failed += counts.failed;
    total.ok += counts.ok;
  }
  return total;
};

export const runtimeHealthEvents = (series: RuntimeHealthSeries) => {
  const oldest = Date.now() - RETENTION_MS;
  return (log.series.get(series) ?? []).filter((event) => event.at >= oldest);
};

/** Forget everything recorded, for tests. Live runtimes keep reporting. */
export const clearRuntimeHealthLog = () => {
  log.counts.clear();
  log.lastSuccess.clear();
  log.series.clear();
  log.tenantIds.clear();
  log.tenants.clear();
  log.waiting.clear();
};
