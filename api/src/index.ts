import { WorkerEntrypoint } from "cloudflare:workers";
import { P, decodeBatch, decodeFramed, encodeBatch, encodeFramed, type Changes, type ChangesFrom, type DeleteAccount, type Head, type HistoryOf, type LinkSignIn, type MoveHead, type NewExport, type NewLibrary, type Push, type RenameLibrary, type Restore, type Shas } from "../../shared/api";
import { isKind, isSha, objectSha, type Kind } from "../../shared/objects";
import { authenticate, emailStart, link, signIn, signInApple, signInEmail, unlink, type Who } from "./auth";
import { getBlob, putBlob } from "./blobs";
import type { Env } from "./env";
import { ApiError, body, errorResponse, fail, json, newId, now } from "./http";
import { blobKey } from "./jobs";
import { ensureMigrated } from "./migrate";
import type { Moved } from "./library";
import * as ops from "./ops";
import { zoneOf, type Zone } from "./zip";

export { Account } from "./account";
export { Library } from "./library";
export { Limiter } from "./limiter";

export class Internal extends WorkerEntrypoint<Env> {
  private api = ops.internalApi(this.env);
  signIn(idToken: string, nonce: string | null, deviceName: string, ip: string | null = null) { return this.api.signIn(idToken, nonce, deviceName, ip); }
  signInApple(identityToken: string, code: string | null, nonce: string, name: string, deviceName: string, ip: string | null = null) { return this.api.signInApple(identityToken, code, nonce, name, deviceName, ip); }
  emailStart(email: string, ip: string | null = null) { return this.api.emailStart(email, ip); }
  signInEmail(email: string, code: string, deviceName: string, ip: string | null = null) { return this.api.signInEmail(email, code, deviceName, ip); }
  link(user: string, b: LinkSignIn, nonce: string | null) { return this.api.link(user, b, nonce); }
  unlink(user: string, provider: string) { return this.api.unlink(user, provider); }
  me(user: string) { return this.api.me(user); }
  libraries(user: string) { return this.api.libraries(user); }
  deleteLibrary(user: string, id: string) { return this.api.deleteLibrary(user, id); }
  undeleteLibrary(user: string, id: string) { return this.api.undeleteLibrary(user, id); }
  sessions(user: string, current: string | null) { return this.api.sessions(user, current); }
  revokeSessions(user: string, id: string | null, current: string | null) { return this.api.revokeSessions(user, id, current); }
  deleteAccount(user: string, confirm: string) { return this.api.deleteAccount(user, confirm); }
  startExport(user: string, history: boolean, tz: Zone = null) { return this.api.startExport(user, history, tz); }
  exports(user: string) { return this.api.exports(user); }
  exportStatus(user: string, id: string) { return this.api.exportStatus(user, id); }
  status() { return this.api.status(); }
}

export default {
  async fetch(req: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    let r: Response;
    try {
      r = await route(req, env, ctx);
    } catch (e) {
      if (e instanceof ApiError) r = errorResponse(e);
      else { console.error(e); r = errorResponse(new ApiError("internal", "something went wrong on our side")); }
    }
    return hardened(r);
  },
  async scheduled(_c: ScheduledController, env: Env, ctx: ExecutionContext) {
    ctx.waitUntil(ops.due(env));
  },
} satisfies ExportedHandler<Env>;

function hardened(r: Response): Response {
  if (r.status === 101 || r.webSocket) return r;
  const h = new Headers(r.headers);
  h.set("X-Content-Type-Options", "nosniff");
  h.set("Content-Security-Policy", "default-src 'none'; sandbox; frame-ancestors 'none'");
  return new Response(r.body, { status: r.status, statusText: r.statusText, headers: h });
}

async function route(req: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
  const url = new URL(req.url);
  const parts = url.pathname.split("/").filter(Boolean);
  const m = req.method;
  const is = (method: string, ...path: string[]) => m === method && parts.length === path.length && path.every((p, i) => p === "*" || p === parts[i]);

  if (is("GET", "v1", "status")) return json(ops.status(env));

  await ensureMigrated(env);

  if (is("GET", "v1", "exports", "*", "*")) return ops.downloadExport(env, ctx, parts[2], parts[3], url.searchParams.get("day"), (req.cf?.timezone as string | undefined) ?? null);

  const ws = req.headers.get("Upgrade")?.toLowerCase() === "websocket";
  const protocol = Number(req.headers.get(P.headers.protocol) ?? (ws ? url.searchParams.get("protocol") : null));
  if (!(protocol >= 1)) fail("upgrade_required", "update Kiku to keep syncing");

  if (is("POST", "v1", "auth", "google")) return json(await signIn(env, req));
  if (is("POST", "v1", "auth", "apple")) return json(await signInApple(env, req));
  if (is("POST", "v1", "auth", "email", "start")) return json(await emailStart(env, req));
  if (is("POST", "v1", "auth", "email", "verify")) return json(await signInEmail(env, req));

  const who = await authenticate(env, req, ctx);
  const account = env.ACCOUNT.get(env.ACCOUNT.idFromName(who.user));
  if (!(await account.take("requests", 1, P.requests_per_minute, 60_000))) fail("rate_limited", "too many requests", { retry_after: 10 });

  if (is("POST", "v1", "auth", "logout")) { await ops.revokeSessions(env, who.user, ops.sessionId(who.session)); return json({}); }
  if (is("GET", "v1", "sessions")) return json({ sessions: await ops.sessionsOf(env, who.user, who.session) });
  if (is("DELETE", "v1", "sessions")) return json(await ops.revokeSessions(env, who.user, null, who.session));
  if (is("DELETE", "v1", "sessions", "*")) return json(await ops.revokeSessions(env, who.user, parts[2], who.session));
  if (is("GET", "v1", "me")) return json(await ops.me(env, who.user));
  if (is("POST", "v1", "me", "sign-ins")) return json({ sign_ins: await link(env, who.user, await body<LinkSignIn>(req)) });
  if (is("DELETE", "v1", "me", "sign-ins", "*")) return json({ sign_ins: await unlink(env, who.user, parts[3]) });

  if (is("DELETE", "v1", "me") && who.web) fail("forbidden", "delete the account on the account page");
  if (is("DELETE", "v1", "me")) { await ops.deleteAccount(env, who.user, (await body<DeleteAccount>(req)).confirm); return json({}, 202); }
  if (is("POST", "v1", "me", "export")) {
    const b = req.headers.get("Content-Length") === "0" ? {} : await body<NewExport>(req).catch(() => ({} as NewExport));

    return json(await ops.startExport(env, who.user, b.history === true, zoneOf(b.tz_offset, req.cf?.timezone)), 202);
  }
  if (is("GET", "v1", "me", "export")) return json({ exports: await ops.exportsOf(env, who.user) });
  if (is("GET", "v1", "me", "export", "*")) return json(await ops.exportStatus(env, who.user, parts[3]));

  if (is("GET", "v1", "libraries")) {
    if (url.searchParams.get("deleted") === "1") return json({ libraries: await ops.deletedLibraries(env, who.user) });
    return json({ libraries: await ops.libraries(env, who.user) });
  }
  if (is("POST", "v1", "libraries")) {
    const b = await body<NewLibrary>(req);
    const name = typeof b.name === "string" ? b.name.trim().slice(0, 255) : "";
    if (!name || !Number.isSafeInteger(b.format)) fail("bad_request", "name and format");
    if (b.format > P.format) fail("upgrade_required", "the folder's format is newer than the service's");
    const id = newId("l_"), t = now();
    await env.DB.prepare("INSERT INTO libraries (id, user_id, name, format, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)").bind(id, who.user, name, b.format, t, t).run();
    return json(ops.library({ id, name, format: b.format, head: null, created_at: t, updated_at: t, bytes: 0, files: 0 }), 201);
  }
  if (is("POST", "v1", "libraries", "*", "undelete")) return json(await ops.undeleteLibrary(env, who.user, parts[2]));
  if (is("POST", "v1", "libraries", "*", "purge")) return json(await ops.purgeLibrary(env, who.user, parts[2]));
  if (is("GET", "v1", "me", "space")) return json(await ops.space(env, who.user));
  if (parts[0] === "v1" && parts[1] === "libraries" && parts[2]) return inLibrary(req, env, ctx, who, parts[2], parts.slice(3), url);

  if (is("POST", "v1", "objects", "missing")) {
    const b = await body<Shas>(req);
    const shas = checkShas(b.shas);
    return json({ missing: await account.missing(shas) });
  }
  if (is("POST", "v1", "objects", "upload")) return upload(req, env, who, account);
  if (is("POST", "v1", "objects", "batch")) return batch(env, who, account, checkShas((await body<Shas>(req)).shas));
  if (is("PUT", "v1", "objects", "*")) return putObject(req, env, who, account, parts[2]);
  if (is("GET", "v1", "objects", "*")) return getObject(req, env, who, account, parts[2]);

  return fail("not_found", `no route ${m} ${url.pathname}`);
}

function checkShas(shas: unknown): string[] {
  if (!Array.isArray(shas) || shas.length > P.max_shas_per_request || !shas.every(isSha)) fail("bad_request", `shas: up to ${P.max_shas_per_request} ids`);
  return shas as string[];
}

type AccountStub = DurableObjectStub<import("./account").Account>;

async function inLibrary(req: Request, env: Env, ctx: ExecutionContext, who: Who, id: string, rest: string[], url: URL): Promise<Response> {
  const account = env.ACCOUNT.get(env.ACCOUNT.idFromName(who.user));
  const row = await env.DB.prepare("SELECT * FROM libraries WHERE id = ? AND user_id = ? AND deleted_at IS NULL").bind(id, who.user).first<any>();
  if (!row) fail("not_found", "no such library");
  const lib = env.LIBRARY.get(env.LIBRARY.idFromName(id));
  const m = req.method, r = rest.join("/");
  if (m === "GET" && r === "") return json(ops.library(row));
  if (m === "PATCH" && r === "") {
    const b = await body<RenameLibrary>(req);
    const name = typeof b.name === "string" ? b.name.trim().slice(0, 255) : "";
    if (!name) fail("bad_request", "name");
    await env.DB.prepare("UPDATE libraries SET name = ?, updated_at = ? WHERE id = ?").bind(name, now(), id).run();
    return json(ops.library({ ...row, name }));
  }
  if (m === "DELETE" && r === "") { await ops.deleteLibrary(env, who.user, id); return json({}); }
  if (m === "POST" && r === "history/clear") return json(await ops.clearHistory(env, who.user, id));
  if (m === "GET" && r === "head") return json(await lib.head());
  if (m === "POST" && r === "head") {
    const b = await body<MoveHead>(req);
    if (!isSha(b.commit) || !(b.expect === null || isSha(b.expect))) fail("bad_request", "expect and commit");
    return moved(env, ctx, id, await lib.move(who.user, b.expect, b.commit, who.device));
  }

  if (m === "POST" && r === "commit") {
    const bytes = await requestBytes(req, "a push is at most 32 MB");
    let push: Push, objs: [string, Kind, Uint8Array][];
    try { [push, objs] = decodeFramed<Push>(bytes); } catch { return fail("bad_request", "bad framing"); }
    if (!push || !isSha(push.commit) || !(push.expect === null || isSha(push.expect))) fail("bad_request", "expect and commit");
    await store(env, who, account, objs, bytes.length);
    return moved(env, ctx, id, await lib.move(who.user, push.expect, push.commit, who.device));
  }
  if (m === "POST" && r === "changes") {
    const b = await body<ChangesFrom>(req);
    if (!b || !(b.from === null || isSha(b.from)) || !(b.to === undefined || b.to === null || isSha(b.to))) fail("bad_request", "from and to");
    const budget = Number.isSafeInteger(b.budget) ? Math.min(Math.max(0, b.budget!), P.max_inline_bytes) : P.max_inline_bytes;
    return changes(env, who, account, await lib.head(), b.from, b.to === undefined ? undefined : b.to, budget);
  }
  if (m === "POST" && r === "restore") {
    const b = await body<Restore>(req);
    if (!isSha(b.commit)) fail("bad_request", "commit");
    const res = await lib.restore(who.user, b.commit, who.device, who.device_name || "Kiku");
    if (res.ok && "unchanged" in res) return json(res.head);
    if (res.ok) ctx.waitUntil(env.DB.prepare("INSERT INTO audit (user_id, kind, detail, time) VALUES (?, 'restore', ?, ?)").bind(who.user, id, now()).run());
    return moved(env, ctx, id, res as Moved);
  }
  if (m === "GET" && r === "log") {
    const before = Number(url.searchParams.get("before") ?? Number.MAX_SAFE_INTEGER);
    const limit = Math.min(500, Math.max(1, Number(url.searchParams.get("limit") ?? 100)));
    return json({ commits: await lib.log(before, limit) });
  }

  if (m === "POST" && r === "history") {
    const path = (await body<HistoryOf>(req)).path;
    if (typeof path !== "string" || !path || path.length > 4096) fail("bad_request", "path");
    const rows = await env.DB.prepare("SELECT commit_sha, sha, size, time, device_name FROM file_versions WHERE library_id = ? AND path = ? ORDER BY seq DESC LIMIT 500").bind(id, path).all<any>();
    return json({ versions: rows.results.map((v) => ({ commit: v.commit_sha, sha: v.sha, size: v.size, time: v.time, device_name: v.device_name })) });
  }
  if (m === "GET" && r === "live") {
    if (req.headers.get("Upgrade") !== "websocket") fail("bad_request", "expected a WebSocket");
    const u = new URL(req.url);
    u.searchParams.set("device", who.device);
    u.searchParams.set("session", ops.sessionId(who.session));
    return lib.fetch(new Request(u, req));
  }
  return fail("not_found", `no route ${m} ${url.pathname}`);
}

function moved(env: Env, ctx: ExecutionContext, id: string, res: Moved): Response {
  if (!res.ok) fail(res.code, res.message, { ...(res.missing ? { missing: res.missing } : {}), ...(res.retry_after ? { retry_after: res.retry_after } : {}), ...(res.code === "head_moved" && res.head ? { head: res.head } : {}) });
  const ok = res as Extract<Moved, { ok: true }>;
  ctx.waitUntil(index(env, id, ok));
  return json(ok.head);
}

async function index(env: Env, lib: string, m: Extract<Moved, { ok: true }>) {
  const { head, entry } = m;
  const ins = env.DB.prepare("INSERT OR IGNORE INTO file_versions (library_id, path, seq, commit_sha, sha, size, time, device_name) VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
  const stmts = m.changes.map((c) => ins.bind(lib, c.path, head.seq, head.commit, c.sha, c.size, entry.time, entry.device_name));

  stmts.push(env.DB.prepare("UPDATE libraries SET head = ?, seq = ?, bytes = ?, files = ?, updated_at = ? WHERE id = ? AND seq < ?").bind(head.commit, head.seq, m.bytes, m.files, now(), lib, head.seq));
  for (let i = 0; i < stmts.length; i += 100) await env.DB.batch(stmts.slice(i, i + 100));
}

async function putObject(req: Request, env: Env, who: Who, account: AccountStub, sha: string): Promise<Response> {
  const kind = req.headers.get(P.headers.object);
  if (!isSha(sha) || !isKind(kind)) fail("bad_request", `an object id and ${P.headers.object}`);
  const len = Number(req.headers.get("Content-Length") ?? 0);
  if (len > P.max_request_bytes) fail("too_large", "an object is at most 32 MB");
  const bytes = new Uint8Array(await req.arrayBuffer());
  if (bytes.length > P.max_request_bytes) fail("too_large", "an object is at most 32 MB");
  if ((await objectSha(kind as Kind, bytes)) !== sha) fail("bad_object", "the object doesn't match its id");
  if (!(await account.take("upload", bytes.length, P.upload_bytes_per_hour, 3_600_000))) fail("rate_limited", "uploading too much at once", { retry_after: 60 });
  if (kind === "blob") {
    if (!(await account.reserve(sha, bytes.length))) fail("quota_exceeded", "the account's space is full");
    try { await putBlob(env, blobKey(who.user, sha), bytes); }
    catch (e) { await account.release(sha); throw e; }
    await account.stored(sha);
  } else if (bytes.length > 4 * 1024 * 1024) {
    fail("too_large", "a tree, commit or chunk list is at most 4 MB");
  } else if (!(await account.putSmall(sha, kind as Kind, bytes.buffer as ArrayBuffer))) {
    fail("quota_exceeded", "the account's space is full");
  }
  return json({});
}

async function getObject(req: Request, env: Env, who: Who, account: AccountStub, sha: string): Promise<Response> {
  if (!isSha(sha)) fail("bad_request", "an object id");
  const hint = req.headers.get(P.headers.object);
  if (hint !== "blob") {
    const [hit] = await account.getSmall([sha]);
    if (hit) return new Response(hit.bytes, { headers: { [P.headers.object]: hit.kind, "Content-Type": "application/octet-stream", "Cache-Control": "private, max-age=31536000, immutable" } });
  }
  const o = await getBlob(env, blobKey(who.user, sha));
  if (!o) fail("not_found", "no such object");
  return new Response(o, { headers: { [P.headers.object]: "blob", "Content-Type": "application/octet-stream", "Cache-Control": "private, max-age=31536000, immutable" } });
}

async function batch(env: Env, who: Who, account: AccountStub, shas: string[]): Promise<Response> {
  const small = new Map((await account.getSmall(shas)).map((o) => [o.sha, [o.kind, new Uint8Array(o.bytes)] as const]));

  const blobs = shas.filter((s) => !small.has(s)).slice(0, 32);
  const heads = new Map(blobs.map((s) => [s, getBlob(env, blobKey(who.user, s)).catch(() => null)] as const));
  const take: [string, Kind, Uint8Array][] = [];
  let size = 0;
  for (const s of shas) {
    const got = small.get(s);
    let item: [string, Kind, Uint8Array], n: number;
    if (got) { item = [s, got[0], got[1]]; n = got[1].length; }
    else {
      const h = heads.get(s);
      if (!h) break;
      const o = await h;
      if (!o) continue;
      item = [s, "blob", o]; n = o.length;
    }
    if (size > 0 && size + n > P.max_batch_bytes) break;
    size += n;
    take.push(item);
  }
  return new Response(encodeBatch(take), { headers: { "Content-Type": "application/octet-stream" } });
}

async function upload(req: Request, env: Env, who: Who, account: AccountStub): Promise<Response> {
  const bytes = await requestBytes(req, "an upload is at most 32 MB");
  let objs: [string, Kind, Uint8Array][];
  try { objs = decodeBatch(bytes); } catch { return fail("bad_request", "bad framing"); }
  await store(env, who, account, objs, bytes.length);
  return json({});
}

async function requestBytes(req: Request, tooLarge: string): Promise<Uint8Array> {
  if (Number(req.headers.get("Content-Length") ?? 0) > P.max_request_bytes) fail("too_large", tooLarge);
  const bytes = new Uint8Array(await req.arrayBuffer());
  if (bytes.length > P.max_request_bytes) fail("too_large", tooLarge);
  return bytes;
}

async function store(env: Env, who: Who, account: AccountStub, objs: [string, Kind, Uint8Array][], size: number) {
  if (objs.length > P.max_upload_objects) fail("bad_request", `at most ${P.max_upload_objects} objects`);
  for (const [sha, kind, b] of objs) {
    if (!isSha(sha)) fail("bad_request", "an object id");
    if (kind !== "blob" && b.length > 4 * 1024 * 1024) fail("too_large", "a tree, commit or chunk list is at most 4 MB");
    if ((await objectSha(kind, b)) !== sha) fail("bad_object", `object ${sha} doesn't match its id`);
  }
  if (!objs.length) return;
  if (!(await account.take("upload", size, P.upload_bytes_per_hour, 3_600_000))) fail("rate_limited", "uploading too much at once", { retry_after: 60 });
  const r = await account.accept(objs.map(([sha, kind, b]) => ({ sha, kind, size: b.length, ...(kind === "blob" ? {} : { bytes: b.slice().buffer as ArrayBuffer }) })));
  if (!r.ok) fail("quota_exceeded", "the account's space is full");
  const blobs = new Map(objs.map(([s, , b]) => [s, b]));
  await Promise.all(r.put.map((s) => putBlob(env, blobKey(who.user, s), blobs.get(s)!)));
  if (r.put.length) await account.storedMany(r.put);
}

async function changes(env: Env, who: Who, account: AccountStub, head: Head, from: string | null, to: string | null | undefined, budget: number): Promise<Response> {
  const target = to === undefined ? head.commit : to;
  const got = from === target ? { changes: [], objects: [] } : await account.changes(from, target);
  const list = got.changes;

  const out: [string, Kind, Uint8Array][] = got.objects.map((o) => [o.sha, o.kind, new Uint8Array(o.bytes)]);
  if (list) {
    const want = new Map<string, number>();
    for (const c of list) if (c.sha && !c.chunks && c.size <= budget) want.set(c.sha, c.size);
    let size = 0, reads = 0;
    for (const [sha, n] of [...want].sort((a, b) => a[1] - b[1])) {
      if (size + n > budget || ++reads > 32) break;
      const b = await getBlob(env, blobKey(who.user, sha));
      if (!b) continue;
      size += b.length;
      out.push([sha, "blob", b]);
    }
  }
  const answer: Changes = { head, to: target, changes: list };
  return new Response(encodeFramed(answer, out), { headers: { "Content-Type": "application/octet-stream" } });
}
