import type { Account } from "./account";
import type { Library } from "./library";
import type { Limiter } from "./limiter";

export interface Env {
  DB: D1Database;

  OBJECTS?: R2Bucket;
  LIBRARY: DurableObjectNamespace<Library>;
  ACCOUNT: DurableObjectNamespace<Account>;

  LIMITER: DurableObjectNamespace<Limiter>;

  ENVIRONMENT: string;

  GOOGLE_CLIENT_IDS?: string;
  SYNC_TOKEN?: string;

  GOOGLE_DESKTOP_CLIENT_ID?: string;
  GOOGLE_DESKTOP_CLIENT_SECRET?: string;

  APPLE_CLIENT_IDS?: string;

  APPLE_P8?: string;
  APPLE_KEY_ID?: string;
  APPLE_TEAM_ID?: string;

  EMAIL?: SendEmail;

  EMAIL_FROM?: string;

  EMAIL_CODE_SECRET?: string;

  DEV_AUTH?: string;

  TEST_AUTH_SECRET?: string;

  PUBLIC_API: string;

  PUBLIC_WEB?: string;

  SIGNUP?: string;

  MIN_APP?: string;
}
