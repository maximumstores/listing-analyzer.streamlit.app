import { allowedDomain, isAllowedEmail } from "./domain";

/**
 * Только для локальной разработки (`next dev`): войти без Google под этой почтой
 * (AUTH_DEV_BYPASS_EMAIL, только рабочий домен). В production-сборке (Cloud Run,
 * NODE_ENV=production) не работает никогда.
 */
export function devBypassEmail(env: NodeJS.ProcessEnv = process.env): string | null {
  if (env.NODE_ENV !== "development") return null;
  const e = env.AUTH_DEV_BYPASS_EMAIL?.trim().toLowerCase();
  return e && isAllowedEmail(e, allowedDomain(env)) ? e : null;
}

/**
 * Куда вернуть после входа: только относительный путь внутри студии
 * (без «//», схем и обратных слэшей — защита от открытого редиректа).
 */
export function safeNext(next: string | null | undefined): string {
  if (!next || !next.startsWith("/") || next.startsWith("//") || next.includes("\\")) return "/overview";
  if (next.startsWith("/login") || next.startsWith("/api/")) return "/overview";
  return next;
}
