import { DurableObject } from "cloudflare:workers";
import { P } from "../../shared/api";
import type { Env } from "./env";
import { fail, sha256hex } from "./http";

export class Limiter extends DurableObject<Env> {

  async take(capacity: number, periodMs: number): Promise<boolean> {
    const t = Date.now();
    const b = (await this.ctx.storage.get<[number, number]>("b")) ?? [capacity, t];
    const tokens = Math.min(capacity, b[0] + ((t - b[1]) / periodMs) * capacity);
    const ok = tokens >= 1;
    await this.ctx.storage.put("b", [ok ? tokens - 1 : tokens, t]);
    await this.ctx.storage.setAlarm(t + 2 * periodMs);
    return ok;
  }
  async alarm() { await this.ctx.storage.deleteAll(); }
}

export const clientIp = (req: Request): string | null => req.headers.get("CF-Connecting-IP");

export const ipHash = async (ip: string) => (await sha256hex(`quiet-ip:${ip}`)).slice(0, 32);

export async function take(env: Env, name: string, capacity: number, periodMs: number): Promise<boolean> {
  return env.LIMITER.get(env.LIMITER.idFromName(name)).take(capacity, periodMs);
}

export async function limitSignIn(env: Env, ip: string | null) {
  if (!ip) return;
  if (!(await take(env, `sign-in:${await ipHash(ip)}`, P.auth_per_ip_per_minute, 60_000))) fail("rate_limited", "too many sign-ins from this network; try again in a minute", { retry_after: 60 });
}
