/**
 * С какого адреса человек пришёл в студии.
 *
 * У студии два адреса: свой домен и адрес Cloud Run (*.run.app). Вход, возврат после
 * Google и выход должны остаться на том адресе, с которого пришли. Поэтому адрес
 * берём из запроса, а не из AUTH_URL (AUTH_URL задаёт один адрес на всё).
 *
 * Без обёртки обработчик /api/auth видит адрес сервера внутри контейнера
 * (https://0.0.0.0:8080), а не тот, что в браузере. Поэтому:
 *   - хост берём из заголовков x-forwarded-host / host;
 *   - пропускаем только хосты из STUDIO_HOSTS (список через запятую). Чужой хост
 *     (подставленный заголовок) заменяется первым адресом из списка — в ссылку
 *     возврата Google и в адрес после выхода он не попадает;
 *   - протокол всегда https (Cloud Run отвечает только по https).
 *
 * STUDIO_HOSTS не задан (локальный `npm run dev`) — запрос не меняем.
 */

export function studioHosts(env: NodeJS.ProcessEnv = process.env): string[] {
  return (env.STUDIO_HOSTS ?? "")
    .split(",")
    .map((h) => h.trim().toLowerCase())
    .filter(Boolean);
}

/** Имя хоста без порта, в нижнем регистре; первое значение, если их несколько. */
function hostName(value: string | null): string | null {
  const v = value?.split(",")[0]?.trim().toLowerCase();
  if (!v) return null;
  return v.replace(/:\d+$/, "");
}

/** Хост из списка, с которого пришёл запрос; null — список пуст. */
export function publicHost(headers: Headers, hosts: string[] = studioHosts()): string | null {
  if (hosts.length === 0) return null;
  for (const h of [hostName(headers.get("x-forwarded-host")), hostName(headers.get("host"))]) {
    if (h && hosts.includes(h)) return h;
  }
  return hosts[0];
}

/** https://<хост из списка> или null (список пуст). */
export function publicOrigin(headers: Headers, hosts: string[] = studioHosts()): string | null {
  const host = publicHost(headers, hosts);
  return host ? `https://${host}` : null;
}

/**
 * Заголовки, в которых хост и протокол — проверенные. Их видят дальше
 * страницы, server actions (signIn / signOut строят адрес по x-forwarded-host)
 * и обработчик /api/auth. null — список пуст, заголовки не трогаем.
 */
export function publicHeaders(headers: Headers, hosts: string[] = studioHosts()): Headers | null {
  const host = publicHost(headers, hosts);
  if (!host) return null;
  const h = new Headers(headers);
  h.set("host", host);
  h.set("x-forwarded-host", host);
  h.set("x-forwarded-proto", "https");
  return h;
}

/** Адрес запроса с проверенным origin (путь и параметры — как были). */
export function publicUrl(url: string, headers: Headers, hosts: string[] = studioHosts()): string | null {
  const origin = publicOrigin(headers, hosts);
  if (!origin) return null;
  const u = new URL(url);
  return `${origin}${u.pathname}${u.search}`;
}
