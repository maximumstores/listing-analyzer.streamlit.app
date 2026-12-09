/**
 * Журнал входов. Пишем одну строку JSON в stdout — Cloud Run кладёт её в
 * Cloud Logging (jsonPayload). Отдельный log sink переносит события
 * event = "studio_login" в BigQuery (датасет studio_audit). У сервис-аккаунта studio-run@
 * прав на запись в BigQuery нет и не нужно.
 */
export type LoginEvent = {
  event: "studio_login";
  result: "allowed" | "denied";
  email: string | null;
  reason?: string;
  at: string;
};

export function loginEvent(
  result: LoginEvent["result"],
  email: string | null,
  reason?: string,
  now: Date = new Date(),
): LoginEvent {
  return { event: "studio_login", result, email, ...(reason ? { reason } : {}), at: now.toISOString() };
}

export function writeLoginEvent(e: LoginEvent): void {
  // severity и message — поля, которые Cloud Logging понимает сам
  console.log(
    JSON.stringify({
      severity: e.result === "allowed" ? "NOTICE" : "WARNING",
      message: `studio_login ${e.result} ${e.email ?? "-"}`,
      ...e,
    }),
  );
}
