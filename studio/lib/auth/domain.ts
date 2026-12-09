/**
 * Кого пускаем в студию: только подтверждённые почты рабочего домена.
 * Подсказка hd= в окне Google — только для удобства; решает эта проверка.
 */

export const DEFAULT_ALLOWED_DOMAIN = "maximumstores.online";

export function allowedDomain(env: NodeJS.ProcessEnv = process.env): string {
  return (env.STUDIO_ALLOWED_DOMAIN || DEFAULT_ALLOWED_DOMAIN).trim().toLowerCase();
}

/** Что Google отдаёт в id_token (нужные нам поля). */
export type GoogleProfileLike = {
  email?: string | null;
  email_verified?: boolean | string | null;
  hd?: string | null;
};

export type AccessDecision =
  | { allowed: true; email: string }
  | { allowed: false; email: string | null; reason: "no_email" | "not_verified" | "wrong_domain" };

export function checkAccess(profile: GoogleProfileLike | null | undefined, domain: string): AccessDecision {
  const email = profile?.email?.trim().toLowerCase() || null;
  if (!email) return { allowed: false, email: null, reason: "no_email" };
  const verified = profile?.email_verified === true || profile?.email_verified === "true";
  if (!verified) return { allowed: false, email, reason: "not_verified" };
  // и почта, и hd (домен Google Workspace) должны совпасть с рабочим доменом
  const hd = profile?.hd?.trim().toLowerCase();
  if (!email.endsWith(`@${domain}`) || hd !== domain) return { allowed: false, email, reason: "wrong_domain" };
  return { allowed: true, email };
}

/** Почта из уже выданной сессии: та же проверка домена (на случай смены настройки). */
export function isAllowedEmail(email: string | null | undefined, domain: string): boolean {
  return Boolean(email && email.toLowerCase().endsWith(`@${domain}`));
}
