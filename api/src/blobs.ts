import type { Env } from "./env";

const D1_CHUNK = 1_000_000;

function toBytes(data: ArrayBuffer | Uint8Array | number[]): Uint8Array {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  return new Uint8Array(data);
}

export async function putBlob(env: Env, key: string, bytes: Uint8Array): Promise<void> {
  if (env.OBJECTS) {
    await env.OBJECTS.put(key, bytes);
    return;
  }
  const stmts = [env.DB.prepare("DELETE FROM blobs WHERE key = ?").bind(key)];
  if (bytes.length === 0) {
    stmts.push(env.DB.prepare("INSERT INTO blobs (key, part, data) VALUES (?, 0, ?)").bind(key, bytes));
  } else {
    for (let off = 0, part = 0; off < bytes.length; off += D1_CHUNK, part++) {
      stmts.push(
        env.DB.prepare("INSERT INTO blobs (key, part, data) VALUES (?, ?, ?)")
          .bind(key, part, bytes.subarray(off, Math.min(off + D1_CHUNK, bytes.length))),
      );
    }
  }
  await env.DB.batch(stmts);
}

export async function getBlob(env: Env, key: string, range?: { offset: number; length: number }): Promise<Uint8Array | null> {
  if (env.OBJECTS) {
    const o = await env.OBJECTS.get(key, range ? { range } : undefined);
    return o ? new Uint8Array(await o.arrayBuffer()) : null;
  }
  const rows = (await env.DB.prepare("SELECT data FROM blobs WHERE key = ? ORDER BY part")
    .bind(key)
    .all<{ data: ArrayBuffer | Uint8Array | number[] }>()).results;
  if (!rows.length) return null;
  let full: Uint8Array;
  if (rows.length === 1) {
    full = toBytes(rows[0].data);
  } else {
    const parts = rows.map((r) => toBytes(r.data));
    const total = parts.reduce((n, p) => n + p.length, 0);
    full = new Uint8Array(total);
    let at = 0;
    for (const p of parts) {
      full.set(p, at);
      at += p.length;
    }
  }
  if (!range) return full;
  return full.subarray(range.offset, range.offset + range.length);
}

export async function getBlobStream(env: Env, key: string): Promise<{ body: ReadableStream; size: number } | null> {
  if (env.OBJECTS) {
    const o = await env.OBJECTS.get(key);
    return o ? { body: o.body, size: o.size } : null;
  }
  const b = await getBlob(env, key);
  if (!b) return null;
  const body = new ReadableStream({
    start(c) {
      c.enqueue(b);
      c.close();
    },
  });
  return { body, size: b.byteLength };
}

export async function deleteBlobs(env: Env, keys: string[]): Promise<void> {
  if (!keys.length) return;
  if (env.OBJECTS) {
    await env.OBJECTS.delete(keys);
    return;
  }
  for (let i = 0; i < keys.length; i += 90) {
    const part = keys.slice(i, i + 90);
    await env.DB.prepare(`DELETE FROM blobs WHERE key IN (${part.map(() => "?").join(",")})`)
      .bind(...part)
      .run();
  }
}

export async function deletePrefix(env: Env, prefix: string): Promise<boolean> {
  if (env.OBJECTS) {
    const list = await env.OBJECTS.list({ prefix, limit: 1000 });
    if (!list.objects.length) return false;
    await env.OBJECTS.delete(list.objects.map((o) => o.key));
    return true;
  }
  await env.DB.prepare("DELETE FROM blobs WHERE key LIKE ?").bind(`${prefix}%`).run();
  return false;
}

export interface Multipart {
  uploadId: string;
  uploadPart(partNumber: number, data: Uint8Array | ArrayBuffer): Promise<{ partNumber: number; etag: string }>;
  complete(parts: { partNumber: number; etag: string }[]): Promise<void>;
  abort(): Promise<void>;
}

export async function createMultipart(env: Env, key: string): Promise<Multipart> {
  if (env.OBJECTS) {
    return env.OBJECTS.createMultipartUpload(key, { httpMetadata: { contentType: "application/zip" } });
  }
  return resumeMultipart(env, key, "d1");
}

export function resumeMultipart(env: Env, key: string, uploadId: string): Multipart {
  if (env.OBJECTS) {
    return env.OBJECTS.resumeMultipartUpload(key, uploadId);
  }
  return {
    uploadId,
    async uploadPart(partNumber, data) {
      const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
      await putBlob(env, `${key}.part.${partNumber}`, bytes);
      return { partNumber, etag: String(partNumber) };
    },
    async complete(parts) {
      const sorted = [...parts].sort((a, b) => a.partNumber - b.partNumber);
      const chunks: Uint8Array[] = [];
      let total = 0;
      for (const p of sorted) {
        const b = await getBlob(env, `${key}.part.${p.partNumber}`);
        if (b) {
          chunks.push(b);
          total += b.length;
        }
      }
      const joined = new Uint8Array(total);
      let at = 0;
      for (const c of chunks) {
        joined.set(c, at);
        at += c.length;
      }
      await putBlob(env, key, joined);
      await deleteBlobs(env, sorted.map((p) => `${key}.part.${p.partNumber}`));
    },
    async abort() {
      await deletePrefix(env, `${key}.part.`);
    },
  };
}
