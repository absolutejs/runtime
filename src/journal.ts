import { Database } from "bun:sqlite";

export type RuntimeIntent = {
  key: string;
  id: string;
  startedAt: number;
  action: "start" | "restore" | "adopt";
};
export type RuntimeReview = {
  key: string;
  id: string;
  reviewer: string;
  reason: string;
  confirmedSettled: true;
};
/** One journal scope per supervisor. All mutations are committed before returning. */
export type RuntimeJournal = {
  list(): RuntimeIntent[];
  reserve(intent: RuntimeIntent, limit: number): boolean;
  finish(intent: RuntimeIntent): boolean;
  review(review: RuntimeReview, replacement?: RuntimeIntent): boolean;
};
export function createSqliteRuntimeJournal(
  db: Database,
  scope: string,
): RuntimeJournal {
  if (!scope?.trim()) throw Error("Missing runtime journal scope");
  const check = () => {
    if (db.inTransaction)
      throw Error("Use an autocommit runtime journal connection");
  };
  check();
  db.run(
    "CREATE TABLE IF NOT EXISTS runtime_intents(scope TEXT,tenant TEXT,id TEXT,action TEXT,started INTEGER,PRIMARY KEY(scope,tenant))",
  );
  db.run(
    "CREATE TABLE IF NOT EXISTS runtime_reviews(scope TEXT,tenant TEXT,id TEXT,reviewer TEXT,reason TEXT,at INTEGER,replacement TEXT,PRIMARY KEY(scope,id))",
  );
  const insert = db.query("INSERT INTO runtime_intents VALUES(?,?,?,?,?)");
  const remove = db.query(
    "DELETE FROM runtime_intents WHERE scope=? AND tenant=? AND id=?",
  );
  const add = (i: RuntimeIntent) =>
    insert.run(scope, i.key, i.id, i.action, i.startedAt);
  const reserve = db.transaction((i: RuntimeIntent, limit: number) => {
    const row = db
      .query<
        { n: number },
        [string]
      >("SELECT COUNT(*) n FROM runtime_intents WHERE scope=?")
      .get(scope)!;
    if (
      row.n >= limit ||
      db
        .query("SELECT id FROM runtime_intents WHERE scope=? AND tenant=?")
        .get(scope, i.key)
    )
      return false;
    add(i);
    return true;
  });
  const review = db.transaction((r: RuntimeReview, next?: RuntimeIntent) => {
    if (remove.run(scope, r.key, r.id).changes !== 1) return false;
    if (next) add(next);
    db.run("INSERT INTO runtime_reviews VALUES(?,?,?,?,?,?,?)", [
      scope,
      r.key,
      r.id,
      r.reviewer,
      r.reason,
      Date.now(),
      next?.id ?? null,
    ]);
    return true;
  });
  return {
    list() {
      check();
      return db
        .query<
          RuntimeIntent,
          [string]
        >("SELECT tenant AS key,id,action,started AS startedAt FROM runtime_intents WHERE scope=?")
        .all(scope);
    },
    reserve(intent, limit) {
      check();
      return reserve.immediate(intent, limit);
    },
    finish(i) {
      check();
      return remove.run(scope, i.key, i.id).changes === 1;
    },
    review(r, next) {
      check();
      return review.immediate(r, next);
    },
  };
}
export const createMemoryRuntimeJournal = () =>
  createSqliteRuntimeJournal(new Database(":memory:"), "ephemeral");
