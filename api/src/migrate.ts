import type { Env } from "./env";
import { MIGRATIONS } from "./migrations.gen";

let ready: Promise<void> | null = null;

function splitSql(sql: string): string[] {
  const noComments = sql
    .split("\n")
    .map((line) => line.replace(/--.*$/, ""))
    .join("\n");
  return noComments
    .split(";")
    .map((s) => s.trim())
    .filter(Boolean);
}

async function runMigrations(env: Env): Promise<void> {
  await env.DB.prepare(
    "CREATE TABLE IF NOT EXISTS _kiku_migrations (name TEXT PRIMARY KEY, applied_at INTEGER NOT NULL)",
  ).run();
  const done = new Set(
    (await env.DB.prepare("SELECT name FROM _kiku_migrations").all<{ name: string }>()).results.map((r) => r.name),
  );
  for (const m of MIGRATIONS) {
    if (done.has(m.name)) continue;
    for (const stmt of splitSql(m.sql)) {
      try {
        await env.DB.prepare(stmt).run();
      } catch (e: any) {
        const msg = String(e?.message ?? e);
        if (!/already exists|duplicate column/i.test(msg)) throw e;
      }
    }
    await env.DB.prepare("INSERT OR IGNORE INTO _kiku_migrations (name, applied_at) VALUES (?, ?)")
      .bind(m.name, Date.now())
      .run();
  }
}

export function ensureMigrated(env: Env): Promise<void> {
  if (!ready) {
    ready = runMigrations(env).catch((e) => {
      ready = null;
      throw e;
    });
  }
  return ready;
}
