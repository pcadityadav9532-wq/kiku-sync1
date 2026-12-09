import * as zlib from "node:zlib";
import { P } from "../../shared/api";
import { BadObject, decodeChunks, decodeCommit, decodeTree, stored } from "../../shared/objects";
import type { Account } from "./account";
import { createMultipart, deleteBlobs, deletePrefix, getBlob, resumeMultipart } from "./blobs";
import { centralHeader, component, dataDescriptor, end, localHeader, versionName, wallClock } from "./zip";

export type JobName = "purge" | "drop" | "export" | "gc";

export type Step = { state: any; due?: number } | null | "gone";
type Job = (a: Account, user: string, s: any) => Promise<Step>;

const DAY = 86_400_000;
const GRACE = 7 * DAY;

const RELEASE_GRACE = 10 * 60_000;

export const PART = 5 * 1024 * 1024;

export const blobKey = (user: string, sha: string) => `u/${user}/o/${sha}`;

export function jobTables(sql: SqlStorage) {
  sql.exec(`
    CREATE TABLE IF NOT EXISTS gc_todo (sha TEXT PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS gc_roots (sha TEXT PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS gc_hist (sha TEXT NOT NULL, lib TEXT NOT NULL, path TEXT NOT NULL, old INTEGER NOT NULL, PRIMARY KEY (sha, lib, path, old));
    CREATE TABLE IF NOT EXISTS gc_seen (sha TEXT NOT NULL, lib TEXT NOT NULL, path TEXT NOT NULL, PRIMARY KEY (sha, lib, path));
    CREATE TABLE IF NOT EXISTS gc_live (lib TEXT NOT NULL, path TEXT NOT NULL, PRIMARY KEY (lib, path));
    CREATE TABLE IF NOT EXISTS gc_expired (lib TEXT NOT NULL, path TEXT NOT NULL, PRIMARY KEY (lib, path));
    CREATE TABLE IF NOT EXISTS gc_libs (lib TEXT PRIMARY KEY, seq INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS ex_todo (id INTEGER PRIMARY KEY, a TEXT, b TEXT NOT NULL, prefix TEXT NOT NULL, hist INTEGER NOT NULL, time INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS ex_files (n INTEGER PRIMARY KEY, path TEXT NOT NULL, sha TEXT NOT NULL, size INTEGER NOT NULL, chunks TEXT,
      time INTEGER NOT NULL, crc INTEGER NOT NULL DEFAULT 0, off INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS ex_carry (i INTEGER PRIMARY KEY, bytes BLOB NOT NULL);`);
}

const inList = (n: number) => Array(n).fill("?").join(",");

async function gc(a: Account, user: string, s: any): Promise<Step> {
  const env = a.x, t = Date.now();
  switch (s.phase) {
    case "start": {

      const release = !!a.get("release") || (a.get("release_due") ?? Infinity) <= t;

      if (!release && !a.get("dirty") && t - (a.get("gc_full") ?? 0) < GRACE) return finishGc(a, user, null);
      a.sql.exec(CLEAR_GC);

      const libs = (await env.DB.prepare("SELECT id FROM libraries WHERE user_id = ? ORDER BY id").bind(user).all<{ id: string }>()).results.map((r) => r.id);
      a.set("dirty", 0);
      a.set("release", 0);
      a.set("release_due", null);
      return { state: { phase: "thin", epoch: (a.get("gc_epoch") ?? 0) + 1, started: t, libs, i: 0, release } };
    }
    case "thin": {
      const part: string[] = s.libs.slice(s.i, s.i + 6);
      const stmts: D1PreparedStatement[] = [];
      for (const id of part) {
        const r = await env.LIBRARY.get(env.LIBRARY.idFromName(id)).thin(user, s.started, s.started - KEEP_DELETED);
        if (r.head) a.sql.exec("INSERT OR IGNORE INTO gc_todo (sha) VALUES (?)", r.head);

        const recent = new Set(r.recent);
        for (const c of r.retained) a.sql.exec("INSERT OR IGNORE INTO gc_hist (sha, lib, path, old) VALUES (?, ?, '', ?)", c, id, recent.has(c) ? 0 : 1);
        a.sql.exec("INSERT OR REPLACE INTO gc_libs (lib, seq) VALUES (?, ?)", id, r.seq);
        for (let i = 0; i < r.removed.length; i += 90) {
          const seqs = r.removed.slice(i, i + 90);
          stmts.push(env.DB.prepare(`DELETE FROM file_versions WHERE library_id = ? AND seq IN (${inList(seqs.length)})`).bind(id, ...seqs));
        }
      }
      for (let i = 0; i < stmts.length; i += 50) await env.DB.batch(stmts.slice(i, i + 50));
      const i = s.i + part.length;
      return { state: i >= s.libs.length ? { ...s, i, phase: "mark", cur: 1 } : { ...s, i } };
    }
    case "mark": {
      let budget = 1200, empty = false;
      while (budget > 0 && !empty) {
        const rows = a.sql.exec("SELECT sha FROM gc_todo LIMIT 100").toArray();
        if (!rows.length) empty = true;
        for (const r of rows) { a.sql.exec("DELETE FROM gc_todo WHERE sha = ?", r.sha); budget -= mark(a, r.sha as string, s.epoch, s.cur); }
      }
      if (!empty) return { state: s };
      if (s.cur === 1) {

        a.sql.exec("INSERT OR IGNORE INTO gc_hist (sha, lib, path, old) SELECT sha, '', '', 0 FROM gc_roots; DELETE FROM gc_roots;");
        return { state: { ...s, cur: 0 } };
      }

      let hist = 1200;
      while (hist > 0) {
        const rows = a.sql.exec("SELECT sha, lib, path, old FROM gc_hist ORDER BY old LIMIT 100").toArray();
        if (!rows.length) break;
        for (const r of rows) {
          a.sql.exec("DELETE FROM gc_hist WHERE sha = ? AND lib = ? AND path = ? AND old = ?", r.sha, r.lib, r.path, r.old);
          hist -= markOld(a, r.sha as string, r.lib as string, r.path as string, s.epoch, r.old === 1);
        }
      }
      if (hist <= 0) return { state: s };

      a.set("history", a.sql.exec("SELECT COALESCE(SUM(size), 0) AS n FROM objects WHERE created < ? AND NOT (epoch IS ? AND cur IS 1)", s.started, s.epoch).one().n);
      return { state: { ...s, phase: "sweep" } };
    }
    case "sweep": {
      const cutoff = s.started - GRACE;

      const released = s.release ? s.started - RELEASE_GRACE : cutoff;
      for (let k = 0; k < 5; k++) {

        const n = await a.exclusive(async () => {
          const rows = a.sql.exec("SELECT sha, kind, size, created FROM objects WHERE (epoch IS NULL OR epoch != ?) AND (created < ? OR (epoch IS NOT NULL AND created < ?)) LIMIT 1000", s.epoch, cutoff, released).toArray();
          const keys = rows.filter((r) => r.kind === "blob").map((r) => blobKey(user, r.sha as string));
          if (keys.length) { try { await deleteBlobs(env, keys); } catch (e) { console.error(e); return -1; } }
          for (let i = 0; i < rows.length; i += 90) {
            const part = rows.slice(i, i + 90).map((r) => r.sha as string);
            a.sql.exec(`DELETE FROM objects WHERE sha IN (${inList(part.length)})`, ...part);
          }

          const freed = rows.reduce((n, r) => n + ((r.created as number) < s.started ? (r.size as number) : 0), 0);
          if (freed) a.set("history", Math.max(0, (a.get("history") ?? 0) - freed));
          return rows.length;
        });
        if (n < 0) throw new Error("couldn't delete from R2");
        if (n < 1000) {

          if (s.release && a.sql.exec("SELECT COUNT(*) AS n FROM objects WHERE epoch IS NOT NULL AND epoch != ? AND created >= ?", s.epoch, released).one().n)
            a.set("release_due", s.started + RELEASE_GRACE + 60_000);
          await forgetExpired(a);
          return finishGc(a, user, s);
        }
      }
      return { state: s };
    }
  }
  return finishGc(a, user, null);
}

const CLEAR_GC = "DELETE FROM gc_todo; DELETE FROM gc_roots; DELETE FROM gc_hist; DELETE FROM gc_seen; DELETE FROM gc_live; DELETE FROM gc_expired; DELETE FROM gc_libs;";

export const KEEP_DELETED = 30 * DAY;

function markOld(a: Account, sha: string, lib: string, path: string, epoch: number, old: boolean): number {
  const r = a.sql.exec("SELECT kind, bytes, epoch, cur FROM objects WHERE sha = ? AND state = 1", sha).toArray()[0];
  if (!r) return 1;
  if (r.kind === "tree") {

    if (old && r.epoch === epoch && r.cur === 1) return 1;
    if (a.sql.exec("SELECT 1 FROM gc_seen WHERE sha = ? AND lib = ? AND path = ?", sha, lib, path).toArray().length) return 1;
    a.sql.exec("INSERT INTO gc_seen (sha, lib, path) VALUES (?, ?, ?)", sha, lib, path);
  } else if (r.epoch === epoch) return 1;
  const leaf = (s: string) => a.sql.exec("UPDATE objects SET epoch = ?, cur = 0 WHERE sha = ? AND (epoch IS NULL OR epoch != ?)", epoch, s, epoch);
  const push = (s: string, p: string) => a.sql.exec("INSERT OR IGNORE INTO gc_hist (sha, lib, path, old) VALUES (?, ?, ?, ?)", s, lib, p, old ? 1 : 0);
  leaf(sha);
  const b = r.bytes ? new Uint8Array(r.bytes as ArrayBuffer) : null;
  try {
    if (r.kind === "commit" && b) { push(decodeCommit(b).tree, ""); return 2; }
    if (r.kind === "tree" && b) {
      const items = decodeTree(b);
      for (const it of items) {
        const p = path ? `${path}/${it.name}` : it.name;
        if (it.kind !== "dir" && lib) {
          if (!old) a.sql.exec("INSERT OR IGNORE INTO gc_live (lib, path) VALUES (?, ?)", lib, p);
          else if (!a.sql.exec("SELECT 1 FROM gc_live WHERE lib = ? AND path = ?", lib, p).toArray().length) {
            a.sql.exec("INSERT OR IGNORE INTO gc_expired (lib, path) VALUES (?, ?)", lib, p);
            continue;
          }
        }
        const [s, k] = stored(it);
        if (k === "blob") leaf(s); else push(s, p);
        if (it.chunks) leaf(it.sha);
      }
      return 1 + items.length;
    }
    if (r.kind === "chunks" && b) { const c = decodeChunks(b); for (const x of c.chunks) leaf(x); return 1 + c.chunks.length; }
  } catch (e) { if (!(e instanceof BadObject)) throw e; }
  return 1;
}

async function forgetExpired(a: Account) {

  const rows = a.sql.exec("SELECT e.lib, e.path, l.seq FROM gc_expired e JOIN gc_libs l ON l.lib = e.lib").toArray();
  const del = a.x.DB.prepare("DELETE FROM file_versions WHERE library_id = ? AND path = ? AND seq <= ?");
  const stmts = rows.map((r) => del.bind(r.lib, r.path, r.seq));
  for (let i = 0; i < stmts.length; i += 50) await a.x.DB.batch(stmts.slice(i, i + 50));
}

function mark(a: Account, sha: string, epoch: number, cur: number): number {
  const r = a.sql.exec("SELECT kind, bytes, epoch FROM objects WHERE sha = ? AND state = 1", sha).toArray()[0];
  if (!r || r.epoch === epoch) return 1;
  a.sql.exec("UPDATE objects SET epoch = ?, cur = ? WHERE sha = ?", epoch, cur, sha);
  const leaf = (s: string) => a.sql.exec("UPDATE objects SET epoch = ?, cur = ? WHERE sha = ? AND (epoch IS NULL OR epoch != ?)", epoch, cur, s, epoch);
  const push = (s: string) => a.sql.exec("INSERT OR IGNORE INTO gc_todo (sha) VALUES (?)", s);
  const b = r.bytes ? new Uint8Array(r.bytes as ArrayBuffer) : null;
  try {
    if (r.kind === "commit" && b) { push(decodeCommit(b).tree); return 2; }
    if (r.kind === "tree" && b) {
      const items = decodeTree(b);
      for (const it of items) {
        const [s, k] = stored(it);
        if (k === "blob") leaf(s); else push(s);
        if (it.chunks) leaf(it.sha);
      }
      return 1 + items.length;
    }
    if (r.kind === "chunks" && b) { const c = decodeChunks(b); for (const x of c.chunks) leaf(x); return 1 + c.chunks.length; }
  } catch (e) { if (!(e instanceof BadObject)) throw e; }
  return 1;
}

async function finishGc(a: Account, user: string, s: any): Promise<Step> {
  const t = Date.now();
  if (s) {
    a.set("gc_epoch", s.epoch);
    a.set("gc_full", t);
    a.sql.exec(CLEAR_GC);
  }
  await a.x.DB.prepare("UPDATE users SET gc_at = ? WHERE id = ?").bind(t, user).run();

  const later = a.get("release_due") as number | null;
  return { state: { phase: "start" }, due: a.get("release") ? t : later !== null && later > t ? later : t + DAY };
}

class ExportFailed extends Error {}

class Carry {
  private parts: Uint8Array[] = [];
  length = 0;
  constructor(private a: Account) {
    for (const r of a.sql.exec("SELECT bytes FROM ex_carry ORDER BY i")) this.add(new Uint8Array(r.bytes as ArrayBuffer));
  }
  add(b: Uint8Array) { if (b.length) { this.parts.push(b); this.length += b.length; } }
  take(n: number): Uint8Array {
    const out = new Uint8Array(n);
    let at = 0;
    while (at < n) {
      const p = this.parts[0], k = Math.min(p.length, n - at);
      out.set(p.subarray(0, k), at);
      at += k;
      if (k === p.length) this.parts.shift(); else this.parts[0] = p.subarray(k);
    }
    this.length -= n;
    return out;
  }
  save() {
    const all = this.take(this.length);
    this.add(all);
    this.a.sql.exec("DELETE FROM ex_carry");
    for (let i = 0; i * 1048576 < all.length; i++) this.a.sql.exec("INSERT INTO ex_carry (i, bytes) VALUES (?, ?)", i, all.slice(i * 1048576, (i + 1) * 1048576).buffer);
  }
}

function commitOf(a: Account, sha: string) {
  const b = a.small(sha, "commit");
  if (!b) throw new ExportFailed(`commit ${sha} isn't stored`);
  return decodeCommit(b);
}

function clearExport(a: Account) { a.sql.exec("DELETE FROM ex_todo; DELETE FROM ex_files; DELETE FROM ex_carry;"); }

async function exportJob(a: Account, user: string, s: any): Promise<Step> {
  try { return await exportStep(a, user, s); }
  catch (e) {
    if (!(e instanceof ExportFailed) || s.phase === "fail") throw e;
    console.error("export failed", e.message);
    return exportStep(a, user, { ...s, phase: "fail" });
  }
}

async function exportStep(a: Account, user: string, s: any): Promise<Step> {
  const env = a.x;
  const todo = (prev: string | null, tree: string, prefix: string, hist: number, time: number) =>
    a.sql.exec("INSERT INTO ex_todo (a, b, prefix, hist, time) VALUES (?, ?, ?, ?, ?)", prev, tree, prefix, hist, time);
  switch (s.phase) {
    case "start": {
      clearExport(a);
      const rows = (await env.DB.prepare("SELECT id, name FROM libraries WHERE user_id = ? AND deleted_at IS NULL ORDER BY created_at, id").bind(user).all<any>()).results;

      const used = new Set<string>();
      const libs = rows.map((r) => {
        const base = component(r.name);
        let name = base;
        for (let k = 2; used.has(name.toLowerCase()) || used.has(`${name} (history)`.toLowerCase()); k++) name = `${base} (${k})`;
        used.add(name.toLowerCase()); used.add(`${name} (history)`.toLowerCase());
        return { id: r.id as string, name };
      });
      return { state: { ...s, phase: "libs", libs, li: 0 } };
    }
    case "libs": {
      const part: { id: string; name: string }[] = s.libs.slice(s.li, s.li + 10);
      for (const l of part) {
        const lib = env.LIBRARY.get(env.LIBRARY.idFromName(l.id));
        const commits = s.history ? await lib.commits(user) : [];
        const head = s.history ? commits[commits.length - 1]?.commit ?? null : (await lib.head()).commit;
        if (head) { const c = commitOf(a, head); todo(null, c.tree, l.name, 0, c.time); }
        let prev: string | null = null;
        for (const x of commits) {
          const c = commitOf(a, x.commit);
          if (c.tree !== prev) todo(prev, c.tree, `${l.name} (history)`, 1, c.time);
          prev = c.tree;
        }
      }
      const li = s.li + part.length;
      return { state: { ...s, li, phase: li >= s.libs.length ? "plan" : "libs" } };
    }
    case "plan": {

      let budget = 800, empty = false;
      while (budget > 0) {
        const r = a.sql.exec("SELECT id, a, b, prefix, hist, time FROM ex_todo ORDER BY id LIMIT 1").toArray()[0];
        if (!r) { empty = true; break; }
        a.sql.exec("DELETE FROM ex_todo WHERE id = ?", r.id);
        let items, old;
        try { old = new Map((r.a ? a.tree(r.a as string) : []).map((i) => [i.name, i])); items = a.tree(r.b as string); }
        catch (e) { throw new ExportFailed(`tree: ${(e as Error).message}`); }
        for (const it of items) {
          const o = old.get(it.name);
          if (o && o.kind === it.kind && o.sha === it.sha && o.chunks === it.chunks) continue;
          const path = `${r.prefix}/${it.name}`;
          if (it.kind === "dir") todo(o?.kind === "dir" ? o.sha : null, it.sha, path, r.hist as number, r.time as number);

          else if (r.hist && !a.sql.exec("SELECT 1 FROM objects WHERE sha = ? AND state = 1", it.chunks ?? it.sha).toArray().length) continue;
          else a.sql.exec("INSERT INTO ex_files (path, sha, size, chunks, time) VALUES (?, ?, ?, ?, ?)",
            r.hist ? versionName(path, wallClock(r.time as number, s.tz ?? null)) : path, it.sha, it.size ?? 0, it.chunks ?? null, r.time);
        }
        budget -= 1 + items.length;
      }
      if (!empty) return { state: s };
      const up = await createMultipart(env, s.key);
      const first = (a.sql.exec("SELECT MIN(n) AS n FROM ex_files").one().n as number | null) ?? 0;
      return { state: { ...s, phase: "write", uploadId: up.uploadId, parts: [], pos: 0, n: first, off: -1, crc: 0 } };
    }
    case "write":
    case "cd": {
      const up = resumeMultipart(env, s.key, s.uploadId);
      const out = new Carry(a), st = { ...s, parts: [...s.parts] };
      const push = (b: Uint8Array) => { out.add(b); st.pos += b.length; };
      const flush = async (last: boolean) => {
        while (out.length >= PART) { const p = await up.uploadPart(st.parts.length + 1, out.take(PART)); st.parts.push({ partNumber: p.partNumber, etag: p.etag }); }
        if (last && (out.length > 0 || st.parts.length === 0)) { const p = await up.uploadPart(st.parts.length + 1, out.take(out.length)); st.parts.push({ partNumber: p.partNumber, etag: p.etag }); }
      };
      if (st.phase === "write") {
        let reads = 0, bytes = 0;
        while (reads < 20 && bytes < PART) {
          const f = a.sql.exec("SELECT n, path, sha, size, chunks, time FROM ex_files WHERE n >= ? ORDER BY n LIMIT 1", st.n).toArray()[0] as any;
          if (!f) { st.phase = "cd"; st.cdStart = st.pos; st.cdN = 0; break; }
          if (st.off < 0) { a.sql.exec("UPDATE ex_files SET off = ? WHERE n = ?", st.pos, f.n); push(localHeader(f.path, wallClock(f.time, st.tz ?? null))); st.off = 0; st.crc = 0; }
          if (st.off < f.size) {
            const data = await readRange(a, user, f, st.off, Math.min(f.size - st.off, PART - bytes));
            reads++;
            st.crc = zlib.crc32(data, st.crc);
            push(data);
            st.off += data.length; bytes += data.length;
          }
          if (st.off >= f.size) {
            push(dataDescriptor(st.crc, f.size));
            a.sql.exec("UPDATE ex_files SET crc = ? WHERE n = ?", st.crc, f.n);
            st.n = f.n + 1; st.off = -1;
          }
          await flush(false);
        }
      }
      if (st.phase === "cd") {
        const rows = a.sql.exec("SELECT n, path, time, crc, size, off FROM ex_files WHERE n >= ? ORDER BY n LIMIT 2000", st.cdN).toArray() as any[];
        for (const r of rows) push(centralHeader(r.path, wallClock(r.time, st.tz ?? null), r.crc, r.size, r.off));
        if (rows.length) st.cdN = rows[rows.length - 1].n + 1;
        if (rows.length < 2000) {
          const count = a.sql.exec("SELECT COUNT(*) AS n FROM ex_files").one().n as number;
          push(end(count, st.cdStart, st.pos - st.cdStart));
          await flush(true);
          await up.complete(st.parts);
          clearExport(a);
          const t = Date.now();
          await env.DB.batch([
            env.DB.prepare("UPDATE exports SET status = 'ready', ready_at = ?, expires_at = ?, bytes = ?, files = ? WHERE id = ? AND user_id = ? AND status = 'running'").bind(t, t + DAY, st.pos, count, st.id, user),
            env.DB.prepare("INSERT INTO audit (user_id, kind, detail, time) VALUES (?, 'export', ?, ?)").bind(user, st.history ? "history" : "latest", t),
          ]);
          return null;
        }
        await flush(false);
      }
      out.save();
      return { state: st };
    }
    case "fail": {
      if (s.uploadId) { try { await resumeMultipart(env, s.key, s.uploadId).abort(); } catch {  } }
      clearExport(a);
      await env.DB.prepare("UPDATE exports SET status = 'failed' WHERE id = ? AND user_id = ? AND status = 'running'").bind(s.id, user).run();
      return null;
    }
  }
  return null;
}

async function readRange(a: Account, user: string, f: { sha: string; size: number; chunks: string | null }, off: number, want: number): Promise<Uint8Array> {
  let key = blobKey(user, f.sha), at = off, len = want;
  if (f.chunks) {
    const b = a.small(f.chunks, "chunks");
    if (!b) throw new ExportFailed(`chunk list ${f.chunks} isn't stored`);
    const c = decodeChunks(b), cs = P.chunk_size, i = Math.floor(off / cs);
    if (i >= c.chunks.length) throw new ExportFailed(`chunk list ${f.chunks} is short`);
    at = off - i * cs;
    len = Math.min(want, (i === c.chunks.length - 1 ? f.size - i * cs : cs) - at);
    key = blobKey(user, c.chunks[i]);
  }
  const data = await getBlob(a.x, key, { offset: at, length: len });
  if (!data) throw new ExportFailed(`${key} isn't stored`);
  if (!data.length) throw new ExportFailed(`${key} is shorter than its tree says`);
  return data;
}

async function dropLibrary(a: Account, user: string, id: string): Promise<boolean> {
  const env = a.x;
  await env.LIBRARY.get(env.LIBRARY.idFromName(id)).purge(user);
  for (let k = 0; k < 4; k++) {
    const r = await env.DB.prepare("DELETE FROM file_versions WHERE rowid IN (SELECT rowid FROM file_versions WHERE library_id = ? LIMIT 5000)").bind(id).run();
    if ((r.meta.changes ?? 0) < 5000) {
      await env.DB.prepare("DELETE FROM libraries WHERE id = ? AND user_id = ?").bind(id, user).run();
      return true;
    }
  }
  return false;
}

async function drop(a: Account, user: string, s: any): Promise<Step> {
  const libs: string[] = [...s.libs];

  const now: string[] = s.now ?? [];
  for (let n = 0; libs.length && n < 4; n++) {

    const due = await a.x.DB.prepare("SELECT 1 FROM libraries WHERE id = ? AND user_id = ? AND deleted_at IS NOT NULL AND deleted_at < ?").bind(libs[0], user, now.includes(libs[0]) ? Date.now() : Date.now() - 30 * DAY).first();
    if (due && !(await dropLibrary(a, user, libs[0]))) return { state: { libs, now } };
    libs.shift();
  }
  if (libs.length) return { state: { libs, now } };

  await a.scheduleGc(user, 0, true, now.length > 0);
  return null;
}

async function purge(a: Account, user: string, s: any): Promise<Step> {
  const env = a.x;
  switch (s.phase) {
    case "start": {
      const ex = a.job("export");
      if (ex?.state.uploadId) { try { await resumeMultipart(env, ex.state.key, ex.state.uploadId).abort(); } catch {  } }
      for (const n of ["export", "gc", "drop"] as const) a.dropJob(n);
      clearExport(a);
      a.sql.exec("DELETE FROM gc_todo; DELETE FROM gc_roots;");
      return { state: { phase: "libraries" } };
    }
    case "libraries": {
      const libs = (await env.DB.prepare("SELECT id FROM libraries WHERE user_id = ? LIMIT 5").bind(user).all<{ id: string }>()).results;
      if (!libs.length) return { state: { phase: "r2", prefix: 0 } };
      for (const l of libs) await dropLibrary(a, user, l.id);
      return { state: s };
    }
    case "r2": {
      const prefixes = [`u/${user}/`, `exports/${user}/`];
      let p: number = s.prefix;
      for (let calls = 0; calls < 30 && p < prefixes.length; calls += 2) {
        if (!(await deletePrefix(env, prefixes[p]))) { p++; }
      }
      return { state: p < prefixes.length ? { ...s, prefix: p } : { phase: "rows" } };
    }
    case "rows": {
      const t = Date.now();
      await env.DB.batch([
        env.DB.prepare("DELETE FROM exports WHERE user_id = ?").bind(user),
        env.DB.prepare("DELETE FROM sessions WHERE user_id = ?").bind(user),
        env.DB.prepare("DELETE FROM identities WHERE user_id = ?").bind(user),
        env.DB.prepare("DELETE FROM apple_tokens WHERE user_id = ?").bind(user),
        env.DB.prepare("DELETE FROM audit WHERE user_id = ?").bind(user),
        env.DB.prepare("DELETE FROM users WHERE id = ?").bind(user),

        env.DB.prepare("INSERT INTO audit (user_id, kind, detail, time) VALUES (?, 'account_deleted', '', ?)").bind(user, t),
      ]);
      return "gone";
    }
  }
  return { state: { phase: "start" } };
}

export const JOBS: Record<JobName, Job> = { purge, drop, export: exportJob, gc };
