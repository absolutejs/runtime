/**
 * `@absolutejs/runtime/health` — the health checks of the runtime, for
 * `@absolutejs/health`. Each check is described, so a status page can import
 * it: what it is called, what a failure means, and whether the public sees it.
 * All of them are for the team.
 *
 *   const checker = createHealthChecker({ checks: createRuntimeHealthChecks() });
 *
 * Nothing to wire, and quiet is never broken: a runtime that starts no tenant
 * passes. One tenant whose own app won't start or keeps crashing warns; many
 * at once, or the spawner itself failing, fails. No message holds a tenant
 * key, a log line, a path or a URL.
 */
import type {
  CheckResult,
  HealthCheckDefinition,
  HealthDescription,
  HealthStatus,
} from "@absolutejs/health";
import {
  runtimeBackoff,
  runtimeCounts,
  runtimeHealthEvents,
  runtimeStopsWaitingSince,
  runtimeTenants,
  type RuntimeFailureKind,
  type RuntimeHealthEvent,
  type RuntimeHealthSeries,
} from "./healthLog";

export { clearRuntimeHealthLog, type RuntimeHealthEvent } from "./healthLog";

export type RuntimeHealthCheckName =
  | "runtime_starts"
  | "runtime_crashes"
  | "runtime_backoff"
  | "runtime_stops"
  | "runtime_checkpoints"
  | "runtime_capacity"
  | "runtime_hooks"
  | "runtime_shutdown";

export type RuntimeHealthOptions = {
  /** Suggested status page heading, for checks you make public. */
  group?: string;
  /** The window failures are counted over. Default 15 min. */
  windowMs?: number;
  /** Failures in a row, with no success between, that fail a check, and
   *  tenants failing with none starting between. Default 3. A spawner whose
   *  command is missing, a full disk and a read-only directory fail at once. */
  failAfter?: number;
  /** Share of calls to the app's hooks failing that warns. Default 0.01. */
  warnShare?: number;
  /** Share of starts that found every slot taken (`maxConcurrent`) that
   *  warns. Default 0.5. */
  capacityShare?: number;
  /** A process still not stopped this long after it was told to fails
   *  `runtime_stops`. Default 30 s. */
  stuckAfterMs?: number;
  /** After the checks are created, how long a failing check passes (with
   *  `observed.wouldBe`). Default 2 min. */
  graceMs?: number;
  /** Leave out checks for parts the app doesn't use. */
  exclude?: readonly RuntimeHealthCheckName[];
  /** Per check: change its title, impact, audience, group or summary. */
  describe?: Partial<
    Record<RuntimeHealthCheckName, Partial<HealthDescription>>
  >;
  /** Clock, for tests. */
  now?: () => number;
};

const SOURCE = "@absolutejs/runtime";
const MINUTE = 60_000;
const DEFAULT_WINDOW_MS = 15 * MINUTE;
const DEFAULT_GRACE_MS = 2 * MINUTE;
const DEFAULT_STUCK_MS = 30_000;
const DEFAULT_FAIL_AFTER = 3;
const DEFAULT_WARN_SHARE = 0.01;
const DEFAULT_CAPACITY_SHARE = 0.5;
/* Half of them failing is broken, even when others get through. */
const BROKEN_SHARE = 0.5;
const ATTEMPTS_TO_JUDGE = 5;

/* These stay until something changes, so one is enough. */
const LASTING: readonly RuntimeHealthEvent["kind"][] = [
  "full",
  "missing",
  "readonly",
];
const REASONS: Partial<Record<RuntimeFailureKind, string>> = {
  busy: ": the machine is out of processes, files or memory",
  down: ": it can't be reached",
  exited: ": the app exits before it is ready",
  full: ": the disk is full",
  lost: ": the restored process's port was forgotten (it is kept in memory only)",
  missing: ": the command or the tenant's directory isn't found",
  port: ": the spawner answered with an invalid port",
  readiness: ": the app doesn't answer its readiness check in time",
  readonly: ": it can't be written or run by this user",
  timeout: ": it doesn't answer in time",
};

const verdict = (
  status: HealthStatus,
  message: string,
  observed?: Record<string, unknown>,
): CheckResult => ({ message, status, ...(observed && { observed }) });

const failuresInRow = (events: readonly RuntimeHealthEvent[]) =>
  events.slice(events.findLastIndex((event) => event.ok) + 1);

const plural = (count: number, one: string, many: string) =>
  `${count} ${count === 1 ? one : many}`;
const times = (count: number) => plural(count, "time", "times");

const sameReason = (kinds: readonly (RuntimeFailureKind | undefined)[]) => {
  const [first] = kinds;
  return first !== undefined && kinds.every((kind) => kind === first)
    ? (REASONS[first] ?? "")
    : "";
};
const reason = (events: readonly RuntimeHealthEvent[]) =>
  sameReason(
    events.map((event) => (event.kind === "success" ? undefined : event.kind)),
  );

/* For what people can do without: it never takes the status page down. */
const atMostWarn = (result: CheckResult): CheckResult =>
  result.status === "fail" ? { ...result, status: "warn" } : result;

export const createRuntimeHealthChecks = (
  options: RuntimeHealthOptions = {},
) => {
  const now = options.now ?? Date.now;
  const createdAt = now();
  const windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
  const failAfter = options.failAfter ?? DEFAULT_FAIL_AFTER;
  const warnShare = options.warnShare ?? DEFAULT_WARN_SHARE;
  const capacityShare = options.capacityShare ?? DEFAULT_CAPACITY_SHARE;
  const stuckAfterMs = options.stuckAfterMs ?? DEFAULT_STUCK_MS;
  const graceMs = options.graceMs ?? DEFAULT_GRACE_MS;
  const excluded = new Set(options.exclude ?? []);
  const inWindow = `in the last ${Math.round(windowMs / MINUTE)} min`;

  const graced = (result: CheckResult): CheckResult =>
    result.status !== "pass" && now() - createdAt < graceMs
      ? verdict("pass", `Starting: ${result.message}`, {
          ...result.observed,
          wouldBe: result.status,
        })
      : result;

  const checks: HealthCheckDefinition[] = [];
  const add = (
    name: RuntimeHealthCheckName,
    description: Omit<HealthDescription, "impact"> &
      Partial<Pick<HealthDescription, "impact">>,
    check: () => CheckResult | Promise<CheckResult>,
  ) => {
    if (excluded.has(name)) return;
    const audience =
      options.describe?.[name]?.audience ?? description.audience ?? "team";
    checks.push({
      check: async () => graced(await check()),
      describe: {
        impact: "degraded",
        ...(options.group && audience === "public" && { group: options.group }),
        ...description,
        ...options.describe?.[name],
        audience,
        source: SOURCE,
      },
      kind: "readiness",
      name,
    });
  };

  /* Each part is judged by itself, so one that always fails can't hide behind
   * the others. */
  const judge = (
    series: RuntimeHealthSeries,
    words: { failed: string; working: string },
    settings: { share?: number } = {},
  ) => {
    const since = now() - windowMs;
    const tolerated = settings.share ?? 0;
    const events = runtimeHealthEvents(series).filter(
      (event) => event.at >= since,
    );
    const parts = [...Map.groupBy(events, (event) => event.key)].map(
      ([key, own]) => {
        const counts = runtimeCounts(series, key, since);
        return {
          counts,
          failures: own.filter((event) => !event.ok),
          key,
          row: failuresInRow(own),
          share: counts.failed / Math.max(1, counts.failed + counts.ok),
        };
      },
    );
    const worst = parts.toSorted((a, b) => b.row.length - a.row.length);
    const observed = {
      failing: parts
        .filter((part) => part.failures.length > 0)
        .map((part) => part.key),
      failures: parts.reduce((sum, part) => sum + part.counts.failed, 0),
      failuresInRow: worst[0]?.row.length ?? 0,
      successes: parts.reduce((sum, part) => sum + part.counts.ok, 0),
      windowMs,
    };
    const stays = worst.find(({ row }) => {
      const last = row.at(-1);
      return last !== undefined && LASTING.includes(last.kind);
    });
    if (stays)
      return verdict(
        "fail",
        `${words.failed}${reason(stays.row.slice(-1))}`,
        observed,
      );
    const [longest] = worst;
    if (longest && longest.row.length >= failAfter)
      return verdict(
        "fail",
        `${words.failed} ${times(longest.row.length)} in a row${reason(longest.row)}`,
        observed,
      );
    const message = (part: (typeof parts)[number]) =>
      `${words.failed} ${times(part.counts.failed)} ${inWindow}${reason(part.failures)}`;
    const broken = parts.find(
      ({ counts, share }) =>
        counts.failed + counts.ok >= ATTEMPTS_TO_JUDGE && share >= BROKEN_SHARE,
    );
    if (broken) return verdict("fail", message(broken), observed);
    const some = parts.find(
      ({ failures, share }) => failures.length > 0 && share >= tolerated,
    );
    if (some) return verdict("warn", message(some), observed);
    return verdict("pass", words.working, observed);
  };

  add(
    "runtime_starts",
    {
      impact: "major_outage",
      summary:
        "Tenants' apps can't start, so their sites don't answer. One tenant whose own app won't start warns; many at once, or the spawner itself failing, fails.",
      title: "Starting tenants",
    },
    () => {
      const spawner = judge("spawner", {
        failed: "Starting a tenant's process failed",
        working: "Tenant processes start",
      });
      if (spawner.status === "fail") return spawner;
      const since = now() - windowMs;
      const starts = runtimeTenants()
        .map((tenant) => tenant.lastStart)
        .filter((start) => start !== undefined && start.at >= since);
      const failing = starts.filter((start) => start?.ok === false);
      const observed = {
        failing: failing.length,
        started: starts.length - failing.length,
        windowMs,
      };
      if (failing.length === 0) return { ...spawner, observed };
      const why = sameReason(failing.map((start) => start?.kind));
      const lastStarted = Math.max(
        -Infinity,
        ...starts
          .filter((start) => start?.ok === true)
          .map((start) => start?.order ?? 0),
      );
      const inRow = failing.filter(
        (start) => (start?.order ?? 0) > lastStarted,
      );
      if (inRow.length >= failAfter)
        return verdict(
          "fail",
          `${inRow.length} tenants in a row can't start, and none started since${sameReason(inRow.map((start) => start?.kind))}`,
          observed,
        );
      if (
        starts.length >= ATTEMPTS_TO_JUDGE &&
        failing.length / starts.length >= BROKEN_SHARE
      )
        return verdict(
          "fail",
          `${failing.length} of ${starts.length} tenants can't start ${inWindow}${why}`,
          observed,
        );
      return verdict(
        "warn",
        `${plural(failing.length, "tenant", "tenants")} can't start ${inWindow}${why}`,
        observed,
      );
    },
  );

  add(
    "runtime_crashes",
    {
      impact: "partial_outage",
      summary:
        "Tenants' apps crash while serving and start again on the next request. One tenant's app crashing warns; many at once fails.",
      title: "Tenants staying up",
    },
    () => {
      const since = now() - windowMs;
      const tenants = runtimeTenants();
      const active = tenants.filter(
        (tenant) =>
          (tenant.lastStart?.at ?? 0) >= since ||
          tenant.crashes.some((at) => at >= since),
      );
      const crashed = active
        .map((tenant) => tenant.crashes.filter((at) => at >= since).length)
        .filter((crashes) => crashes > 0);
      const looping = crashed.filter((crashes) => crashes >= failAfter).length;
      const observed = {
        crashLooping: looping,
        crashed: crashed.length,
        crashes: crashed.reduce((sum, crashes) => sum + crashes, 0),
        tenants: active.length,
        windowMs,
      };
      if (crashed.length === 0)
        return verdict("pass", "Tenants stay up while serving", observed);
      const message = `${plural(crashed.length, "tenant's app", "tenants' apps")} crashed while serving ${inWindow}${looping > 0 ? `, ${looping} again and again` : ""}`;
      return crashed.length >= failAfter &&
        crashed.length / Math.max(1, active.length) >= BROKEN_SHARE
        ? verdict("fail", message, observed)
        : verdict("warn", message, observed);
    },
  );

  add(
    "runtime_backoff",
    {
      summary:
        "A tenant failed to start so many times in a row that the runtime stopped trying. Fix its app, then call `clearBackoff(key)`; until then its site doesn't answer.",
      title: "Tenants no longer retried",
    },
    () => {
      const { backoff, gaveUp } = runtimeBackoff();
      const observed = { backoff, gaveUp };
      return gaveUp > 0
        ? verdict(
            "warn",
            `${plural(gaveUp, "tenant is", "tenants are")} no longer retried after failing to start again and again`,
            observed,
          )
        : verdict("pass", "No tenant has been given up on", observed);
    },
  );

  add(
    "runtime_stops",
    {
      impact: "partial_outage",
      summary:
        "Tenant processes don't stop when told to, so idle tenants keep their memory and shutting down waits. A process that ignores its stop signal has to be killed by hand.",
      title: "Stopping tenant processes",
    },
    () => {
      const stuck = runtimeStopsWaitingSince().filter(
        (startedAt) => now() - startedAt >= stuckAfterMs,
      ).length;
      const result = judge("stops", {
        failed: "Stopping a tenant's process failed",
        working: "Tenant processes stop when told to",
      });
      const observed = { ...result.observed, stuck };
      if (stuck > 0)
        return verdict(
          "fail",
          `${plural(stuck, "tenant process hasn't", "tenant processes haven't")} stopped ${Math.round(stuckAfterMs / 1_000)} seconds after being told to`,
          observed,
        );
      return { ...result, observed };
    },
  );

  add(
    "runtime_checkpoints",
    {
      summary:
        "A checkpoint failed. Review outstanding operations before starting a replacement.",
      title: "Tenant checkpoints",
    },
    () =>
      judge("checkpoints", {
        failed: "Saving or restoring a tenant's checkpoint failed",
        working: "Tenant checkpoints are saved and restored",
      }),
  );

  add(
    "runtime_capacity",
    {
      summary:
        "Tenants start while every slot (`maxConcurrent`) is taken, so starts require approval or are rejected. Raise `maxConcurrent` if the host has room.",
      title: "Tenant slots",
    },
    () => {
      const { reviews } = runtimeBackoff();
      if (reviews)
        return verdict(
          "fail",
          "Outstanding runtime operations require review",
          { reviews },
        );
      const counts = runtimeCounts("capacity", "slots", now() - windowMs);
      const starts = counts.failed + counts.ok;
      const observed = { full: counts.failed, starts, windowMs };
      return starts >= ATTEMPTS_TO_JUDGE &&
        counts.failed / starts >= capacityShare
        ? verdict(
            "warn",
            `Every slot was taken for ${counts.failed} of ${starts} starts ${inWindow}, so starts required approval or were rejected`,
            observed,
          )
        : verdict("pass", "There are slots for new tenants", observed);
    },
  );

  add(
    "runtime_hooks",
    {
      summary:
        "One of the app's own hooks (`onMetrics`, `onLog`, `onTransition`, `shouldIdleKill`, or the egress guard's `allow` and `onDeny`) throws. A throwing `shouldIdleKill` keeps that tenant running; a throwing `allow` fails the request.",
      title: "The app's runtime hooks",
    },
    () =>
      atMostWarn(
        judge(
          "hooks",
          {
            failed: "One of the app's runtime hooks failed",
            working: "The app's runtime hooks work",
          },
          { share: warnShare },
        ),
      ),
  );

  add(
    "runtime_shutdown",
    {
      summary:
        "Shutting the runtime down left tenant processes running. They stay tracked, so calling `dispose()` again retries them.",
      title: "Shutting the runtime down",
    },
    () =>
      atMostWarn(
        judge("shutdown", {
          failed: "Shutting the runtime down failed",
          working: "The runtime shuts down cleanly",
        }),
      ),
  );

  return checks;
};
