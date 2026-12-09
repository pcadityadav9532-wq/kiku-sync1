const enc = new TextEncoder();
const MAX32 = 0xffffffff;

class Out {
  private b: Uint8Array; private v: DataView; at = 0;
  constructor(n: number) { this.b = new Uint8Array(n); this.v = new DataView(this.b.buffer); }
  u16(x: number) { this.v.setUint16(this.at, x, true); this.at += 2; return this; }
  u32(x: number) { this.v.setUint32(this.at, x >>> 0, true); this.at += 4; return this; }
  u64(x: number) { this.v.setBigUint64(this.at, BigInt(x), true); this.at += 8; return this; }
  bytes(x: Uint8Array) { this.b.set(x, this.at); this.at += x.length; return this; }
  done(): Uint8Array { return this.b.subarray(0, this.at); }
}

export type Zone = { offset: number } | { zone: string } | null;

export function zoneOf(offset: unknown, cf: unknown): Zone {
  if (typeof offset === "number" && Number.isInteger(offset) && Math.abs(offset) <= 14 * 60) return { offset };
  if (typeof cf === "string" && cf) try { new Intl.DateTimeFormat("en-US", { timeZone: cf }); return { zone: cf }; } catch {  }
  return null;
}

export function wallClock(t: number, z: Zone): number {
  if (!z) return t;
  if ("offset" in z) return t + z.offset * 60_000;
  try {
    const p = Object.fromEntries(new Intl.DateTimeFormat("en-US", { timeZone: z.zone, hourCycle: "h23", year: "numeric", month: "numeric", day: "numeric", hour: "numeric", minute: "numeric", second: "numeric" })
      .formatToParts(new Date(t)).map((x) => [x.type, x.value]));
    return Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour, +p.minute, +p.second, ((t % 1000) + 1000) % 1000);
  } catch { return t; }
}

function dos(ms: number): [number, number] {
  const d = new Date(Math.max(ms, Date.UTC(1980, 0, 1)));
  const time = (d.getUTCHours() << 11) | (d.getUTCMinutes() << 5) | (d.getUTCSeconds() >> 1);
  const date = ((d.getUTCFullYear() - 1980) << 9) | ((d.getUTCMonth() + 1) << 5) | d.getUTCDate();
  return [time, date];
}

const FLAGS = 0x0808;

export function localHeader(name: string, time: number): Uint8Array {
  const n = enc.encode(name), [t, d] = dos(time);
  return new Out(30 + n.length).u32(0x04034b50).u16(20).u16(FLAGS).u16(0).u16(t).u16(d).u32(0).u32(0).u32(0).u16(n.length).u16(0).bytes(n).done();
}

export function dataDescriptor(crc: number, size: number): Uint8Array {
  return new Out(16).u32(0x08074b50).u32(crc).u32(size).u32(size).done();
}

export function centralHeader(name: string, time: number, crc: number, size: number, offset: number): Uint8Array {
  const n = enc.encode(name), [t, d] = dos(time), z64 = offset >= MAX32;
  const o = new Out(46 + n.length + (z64 ? 12 : 0))
    .u32(0x02014b50).u16(z64 ? 45 : 20).u16(z64 ? 45 : 20).u16(FLAGS).u16(0).u16(t).u16(d)
    .u32(crc).u32(size).u32(size).u16(n.length).u16(z64 ? 12 : 0).u16(0).u16(0).u16(0).u32(0)
    .u32(z64 ? MAX32 : offset).bytes(n);
  if (z64) o.u16(0x0001).u16(8).u64(offset);
  return o.done();
}

export function end(count: number, start: number, size: number): Uint8Array {
  const z64 = count >= 0xffff || start >= MAX32 || size >= MAX32 || start + size >= MAX32;
  const o = new Out(22 + (z64 ? 56 + 20 : 0));
  if (z64) {
    const at = start + size;
    o.u32(0x06064b50).u64(44).u16(45).u16(45).u32(0).u32(0).u64(count).u64(count).u64(size).u64(start);
    o.u32(0x07064b50).u32(0).u64(at).u32(1);
  }
  o.u32(0x06054b50).u16(0).u16(0).u16(Math.min(count, 0xffff)).u16(Math.min(count, 0xffff))
    .u32(Math.min(size, MAX32)).u32(Math.min(start, MAX32)).u16(0);
  return o.done();
}

export function component(name: string): string {
  const s = name.replace(/[\/\\\0]/g, "_").replace(/^\.+$/, "_").trim();
  return s || "Untitled";
}

export function versionName(path: string, time: number): string {
  const d = new Date(time).toISOString();
  const label = `${d.slice(0, 10)} ${d.slice(11, 13)}${d.slice(14, 16)}${d.slice(17, 19)}`;
  const slash = path.lastIndexOf("/");
  const dir = path.slice(0, slash + 1), file = path.slice(slash + 1);
  const dot = file.lastIndexOf(".");
  return dot > 0 ? `${dir}${file.slice(0, dot)} (${label})${file.slice(dot)}` : `${dir}${file} (${label})`;
}
