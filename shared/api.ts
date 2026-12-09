import protocol from "./protocol.json";
import type { Kind } from "./objects";

export const P = protocol;
export type ErrorCode = keyof typeof protocol.errors;
export const H = protocol.headers;

export interface ErrorBody { error: { code: ErrorCode; message: string; retry_after?: number; missing?: string[]; head?: Head } }

export interface GoogleSignIn extends Partial<GoogleCode> { id_token?: string; device_id: string; device_name: string; platform: string }

export interface GoogleCode { code: string; code_verifier: string; redirect_uri: string; nonce: string }

export interface AppleSignIn { identity_token: string; authorization_code?: string; nonce: string; name?: string; device_id: string; device_name: string; platform: string }

export interface EmailStart { email: string }
export interface EmailSent { sent: true; resend_after: number; expires_in: number }
export interface EmailSignIn { email: string; code: string; device_id: string; device_name: string; platform: string }

export const EMAIL_CODE_WRONG = "that code isn't right";
export const EMAIL_CODE_EXPIRED = "that code has expired or was used; ask for a new one";
export interface User { id: string; email: string; name: string; picture: string | null; plan: string }
export interface SignedIn { token: string; user: User }
export interface Usage { current: number; history: number; quota: number }
export interface Limits { max_file_bytes: number; max_files_per_library: number; upload_bytes_per_hour: number }
export interface Me { user: User; usage: Usage; limits: Limits; sign_ins: SignInMethod[] }

export interface Amount { bytes: number; files: number }

export interface Space { usage: Usage; libraries: LibrarySpace[]; deleted: LibrarySpace[] }
export interface LibrarySpace {
  id: string; name: string; deleted: number | null;
  current: Amount; kinds: { documents: Amount; attachments: Amount; trash: Amount; other: Amount };
  history: Amount; largest: { path: string; size: number }[];
  largest_history: { path: string; bytes: number; versions: number; deleted: boolean }[];
}

export const LINK_IN_USE = "it signs in to another Kiku account that has folders";
export const LINK_HAS_ONE = "this account already signs in with another account of that kind";
export interface SignInMethod { provider: "google" | "apple" | "email"; email: string }

export type LinkSignIn = ({ provider: "google"; id_token?: string; nonce?: string } & Partial<Omit<GoogleCode, "nonce">>) | { provider: "email"; email: string; code: string } | ({ provider: "apple" } & Omit<AppleSignIn, "device_id" | "device_name" | "platform">);

export interface Session { id: string; kind: "app" | "cli" | "web"; device_name: string; platform: string; app_version: string; created: number; last_seen: number; current: boolean }
export interface Sessions { sessions: Session[] }

export interface Revoked { revoked: number; current: boolean }
export interface Library { id: string; name: string; format: number; head: string | null; created: number; updated: number; bytes: number; files: number }

export interface DeletedLibrary extends Library { deleted: number; purge_at: number }
export interface DeletedLibraries { libraries: DeletedLibrary[] }
export interface NewLibrary { name: string; format: number }
export interface RenameLibrary { name: string }
export interface Libraries { libraries: Library[] }
export interface Head { commit: string | null; seq: number }
export interface MoveHead { expect: string | null; commit: string }

export interface Push { expect: string | null; commit: string }

export interface ChangesFrom { from: string | null; to?: string | null; budget?: number }

export interface ChangedFile { path: string; before: string | null; sha: string | null; size: number; chunks?: string }

export interface Changes { head: Head; to: string | null; changes: ChangedFile[] | null }
export interface LogEntry { seq: number; commit: string; parent: string | null; time: number; device_name: string; message: string }
export interface Log { commits: LogEntry[] }
export interface FileVersion { commit: string; sha: string | null; size: number; time: number; device_name: string }
export interface History { versions: FileVersion[] }
export interface Restore { commit: string }

export interface DeleteAccount { confirm: string }

export interface HistoryOf { path: string }

export interface NewExport { history?: boolean; tz_offset?: number }

export interface Export {
  id: string;
  status: "running" | "ready" | "downloaded" | "expired" | "failed";
  history: boolean;
  created: number;
  ready: number | null;
  expires: number | null;
  bytes: number;
  files: number;
  url: string | null;
}
export interface Exports { exports: Export[] }
export interface Shas { shas: string[] }
export interface Missing { missing: string[] }
export interface Status { ok: boolean; protocol: number; min_protocol: number; min_app: string | null; message: string | null }
export type Live = { type: "head"; commit: string | null; seq: number } | { type: "ping" } | { type: "pong" };

export function encodeFramed(head: unknown, objects: [string, Kind, Uint8Array][]): Uint8Array {
  const h = new TextEncoder().encode(JSON.stringify(head) + "\n"), b = encodeBatch(objects);
  const out = new Uint8Array(h.length + b.length);
  out.set(h); out.set(b, h.length);
  return out;
}

export function decodeFramed<T>(b: Uint8Array): [T, [string, Kind, Uint8Array][]] {
  const nl = b.indexOf(10);
  if (nl < 0) throw new Error("bad framing");
  let head: T;
  try { head = JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(b.subarray(0, nl))); } catch { throw new Error("bad framing"); }
  return [head, decodeBatch(b.subarray(nl + 1))];
}

export function encodeBatch(objects: [string, Kind, Uint8Array][]): Uint8Array {
  const enc = new TextEncoder();
  const parts = objects.flatMap(([sha, kind, b]) => [enc.encode(`${sha} ${kind} ${b.length}\n`), b]);
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let at = 0;
  for (const p of parts) { out.set(p, at); at += p.length; }
  return out;
}

export function decodeBatch(b: Uint8Array): [string, Kind, Uint8Array][] {
  const dec = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false });
  const out: [string, Kind, Uint8Array][] = [];
  let at = 0;
  while (at < b.length) {
    const nl = b.indexOf(10, at);
    if (nl < 0) throw new Error("bad framing");
    const [sha, kind, len, extra] = dec.decode(b.subarray(at, nl)).split(" ");
    const n = Number(len);
    if (extra !== undefined || !["blob", "tree", "commit", "chunks"].includes(kind) || !Number.isSafeInteger(n) || n < 0 || nl + 1 + n > b.length) throw new Error("bad framing");
    out.push([sha, kind as Kind, b.subarray(nl + 1, nl + 1 + n)]);
    at = nl + 1 + n;
  }
  return out;
}
