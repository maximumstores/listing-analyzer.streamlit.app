import { createActionURL } from "@auth/core";
import { NextRequest } from "next/server";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { studioHosts, publicHeaders, publicHost, publicOrigin, publicUrl } from "./origin";

const NEW = "studio.maximumstores.online";
const OLD = "studio-539448833932.europe-west1.run.app";
const EVIL = "evil.example.com";
const HOSTS = [NEW, OLD];
// так обработчик видит адрес внутри контейнера на Cloud Run
const INTERNAL = "https://0.0.0.0:8080";

const hdr = (o: Record<string, string>) => new Headers(o);

describe("список адресов студии", () => {
  it("STUDIO_HOSTS через запятую, пробелы и регистр не важны", () => {
    expect(studioHosts({ STUDIO_HOSTS: ` ${NEW.toUpperCase()} , ${OLD},` } as unknown as NodeJS.ProcessEnv)).toEqual(HOSTS);
  });
  it("не задан — пусто", () => {
    expect(studioHosts({} as NodeJS.ProcessEnv)).toEqual([]);
  });
});

describe("с какого адреса пришли", () => {
  it("новый адрес остаётся новым", () => {
    expect(publicOrigin(hdr({ host: NEW }), HOSTS)).toBe(`https://${NEW}`);
  });
  it("старый адрес остаётся старым", () => {
    expect(publicOrigin(hdr({ host: OLD }), HOSTS)).toBe(`https://${OLD}`);
  });
  it("порт и регистр не мешают", () => {
    expect(publicHost(hdr({ host: `${NEW.toUpperCase()}:443` }), HOSTS)).toBe(NEW);
  });
  it("чужой host — первый адрес из списка", () => {
    expect(publicHost(hdr({ host: EVIL }), HOSTS)).toBe(NEW);
  });
  it("чужой x-forwarded-host не используется, берём host", () => {
    expect(publicHost(hdr({ host: OLD, "x-forwarded-host": EVIL }), HOSTS)).toBe(OLD);
  });
  it("список пуст (локально) — ничего не меняем", () => {
    expect(publicOrigin(hdr({ host: "localhost:3000" }), [])).toBeNull();
    expect(publicHeaders(hdr({ host: "localhost:3000" }), [])).toBeNull();
  });
  it("адрес запроса: путь и фильтры сохраняются", () => {
    expect(publicUrl(`${INTERNAL}/stock?market=US&store=A`, hdr({ host: OLD }), HOSTS)).toBe(
      `https://${OLD}/stock?market=US&store=A`,
    );
  });
  it("заголовки дальше по цепочке — проверенные", () => {
    const h = publicHeaders(hdr({ host: OLD, "x-forwarded-host": EVIL, "x-forwarded-proto": "http" }), HOSTS)!;
    expect(h.get("host")).toBe(OLD);
    expect(h.get("x-forwarded-host")).toBe(OLD);
    expect(h.get("x-forwarded-proto")).toBe("https");
  });
  it("кнопки «Войти» / «Выйти» (server actions) строят адрес на том же хосте", () => {
    // так next-auth строит адрес в signIn / signOut из заголовков запроса
    const h = publicHeaders(hdr({ host: NEW, "x-forwarded-host": EVIL }), HOSTS)!;
    const env = {} as Record<string, string>;
    expect(createActionURL("signin", "https", h, env, {} as never).origin).toBe(`https://${NEW}`);
    expect(createActionURL("signout", "https", h, env, {} as never).origin).toBe(`https://${NEW}`);
  });
});

/**
 * Настоящий обработчик /api/auth (тот же, что на Cloud Run): ссылка возврата
 * Google и адрес после выхода — на адресе, с которого пришли, и никогда на
 * подставленном x-forwarded-host.
 */
describe("обработчик /api/auth", () => {
  type Route = typeof import("@/app/api/auth/[...nextauth]/route");
  let route: Route;

  beforeAll(async () => {
    vi.stubEnv("AUTH_URL", "");
    vi.stubEnv("NEXTAUTH_URL", "");
    vi.stubEnv("AUTH_SECRET", "test-secret-test-secret-test-secret-123");
    vi.stubEnv("AUTH_TRUST_HOST", "true");
    vi.stubEnv("AUTH_GOOGLE_ID", "test-client.apps.googleusercontent.com");
    vi.stubEnv("AUTH_GOOGLE_SECRET", "test-google-secret");
    vi.stubEnv("STUDIO_HOSTS", HOSTS.join(","));
    // без сети: отдаём настройки Google (OIDC discovery) из теста, остальное — как есть
    const realFetch = globalThis.fetch;
    vi.stubGlobal("fetch", async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input instanceof Request ? input.url : input);
      if (url === "https://accounts.google.com/.well-known/openid-configuration") {
        return Response.json({
          issuer: "https://accounts.google.com",
          authorization_endpoint: "https://accounts.google.com/o/oauth2/v2/auth",
          token_endpoint: "https://oauth2.googleapis.com/token",
          userinfo_endpoint: "https://openidconnect.googleapis.com/v1/userinfo",
          jwks_uri: "https://www.googleapis.com/oauth2/v3/certs",
        });
      }
      return realFetch(input, init);
    });
    delete process.env.AUTH_URL;
    delete process.env.NEXTAUTH_URL;
    route = await import("@/app/api/auth/[...nextauth]/route");
  });
  afterAll(() => {
    vi.unstubAllEnvs();
    vi.unstubAllGlobals();
  });

  const headersFor = (host: string, extra: Record<string, string> = {}) => ({
    host,
    "x-forwarded-proto": "https",
    "x-forwarded-host": EVIL,
    ...extra,
  });

  async function csrf(host: string) {
    const res = await route.GET(new NextRequest(`${INTERNAL}/api/auth/csrf`, { headers: headersFor(host) }));
    const { csrfToken } = (await res.json()) as { csrfToken: string };
    const cookie = res.headers
      .getSetCookie()
      .map((c) => c.split(";")[0])
      .join("; ");
    return { csrfToken, cookie };
  }

  async function post(host: string, action: string, form: Record<string, string>) {
    const { csrfToken, cookie } = await csrf(host);
    const body = new URLSearchParams({ csrfToken, ...form });
    const res = await route.POST(
      new NextRequest(`${INTERNAL}/api/auth/${action}`, {
        method: "POST",
        headers: headersFor(host, { cookie, "content-type": "application/x-www-form-urlencoded" }),
        body,
      }),
    );
    return res.headers.get("location") ?? "";
  }

  for (const host of HOSTS) {
    it(`${host}: ссылка возврата Google — на этом же адресе`, async () => {
      const loc = await post(host, "signin/google", { callbackUrl: "/stock?market=US" });
      const u = new URL(loc);
      expect(u.hostname).toBe("accounts.google.com");
      expect(u.searchParams.get("redirect_uri")).toBe(`https://${host}/api/auth/callback/google`);
      expect(loc).not.toContain(EVIL);
      expect(loc).not.toContain("0.0.0.0");
    });

    it(`${host}: после выхода — /login на этом же адресе`, async () => {
      const loc = await post(host, "signout", { callbackUrl: "/login" });
      expect(loc).toBe(`https://${host}/login`);
      expect(loc).not.toContain(EVIL);
    });
  }

  it("чужой host — ссылка возврата на основной адрес, не на чужой", async () => {
    const loc = await post(EVIL, "signin/google", { callbackUrl: "/overview" });
    expect(new URL(loc).searchParams.get("redirect_uri")).toBe(`https://${NEW}/api/auth/callback/google`);
    expect(loc).not.toContain(EVIL);
  });

  it("возврат на чужой сайт через callbackUrl не проходит", async () => {
    const loc = await post(OLD, "signout", { callbackUrl: `https://${EVIL}/x` });
    expect(new URL(loc).hostname).toBe(OLD);
  });
});
