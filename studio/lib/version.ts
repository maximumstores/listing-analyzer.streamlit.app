/**
 * Версия хаба — короткий хеш коммита. Cloud Build передаёт его при выкате
 * (APP_VERSION=$SHORT_SHA в cloudbuild.yaml). Локально и в тестах — "dev".
 * Наружу (/api/health) отдаётся только она: ни имён таблиц, ни проекта, ни настроек.
 */
const VERSION_RE = /^[0-9a-f]{7,40}$/;

export function appVersion(env: NodeJS.ProcessEnv = process.env): string {
  const v = env.APP_VERSION?.trim().toLowerCase() ?? "";
  return VERSION_RE.test(v) ? v.slice(0, 7) : "dev";
}
