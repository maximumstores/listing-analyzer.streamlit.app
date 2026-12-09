import { describe, expect, it, vi } from "vitest";
import { devBypassEmail, safeNext } from "./dev";
import { allowedDomain, checkAccess, isAllowedEmail } from "./domain";
import { loginEvent, writeLoginEvent } from "./journal";

const D = "maximumstores.online";
const env = (o: Record<string, string>) => o as unknown as NodeJS.ProcessEnv;

describe("кого пускаем", () => {
  it("рабочая почта, подтверждена, hd совпадает — да", () => {
    expect(checkAccess({ email: "Anna@MaximumStores.online", email_verified: true, hd: "maximumstores.online" }, D)).toEqual({
      allowed: true,
      email: "anna@maximumstores.online",
    });
  });
  it("gmail — нет", () => {
    expect(checkAccess({ email: "name@gmail.com", email_verified: true }, D)).toMatchObject({ allowed: false, reason: "wrong_domain" });
  });
  it("почта рабочая, но hd другой (личный аккаунт с такой почтой) — нет", () => {
    expect(checkAccess({ email: "a@maximumstores.online", email_verified: true, hd: undefined }, D)).toMatchObject({
      allowed: false,
      reason: "wrong_domain",
    });
  });
  it("похожий домен — нет", () => {
    expect(checkAccess({ email: "a@evil-maximumstores.online", email_verified: true, hd: "evil-maximumstores.online" }, D)).toMatchObject({ allowed: false });
    expect(checkAccess({ email: "a@maximumstores.online.evil.com", email_verified: true, hd: "maximumstores.online" }, D)).toMatchObject({ allowed: false });
  });
  it("почта не подтверждена — нет", () => {
    expect(checkAccess({ email: "a@maximumstores.online", email_verified: false, hd: D }, D)).toMatchObject({ allowed: false, reason: "not_verified" });
  });
  it("нет почты — нет", () => {
    expect(checkAccess({}, D)).toMatchObject({ allowed: false, reason: "no_email" });
    expect(checkAccess(null, D)).toMatchObject({ allowed: false, reason: "no_email" });
  });
  it("сессия: проверка домена по почте", () => {
    expect(isAllowedEmail("a@maximumstores.online", D)).toBe(true);
    expect(isAllowedEmail("a@gmail.com", D)).toBe(false);
    expect(isAllowedEmail(null, D)).toBe(false);
  });
  it("домен по умолчанию и из переменной", () => {
    expect(allowedDomain(env({}))).toBe(D);
    expect(allowedDomain(env({ STUDIO_ALLOWED_DOMAIN: " Example.COM " }))).toBe("example.com");
  });
});

describe("возврат после входа — только внутри студии", () => {
  it.each([
    ["/stock?market=US", "/stock?market=US"],
    ["//evil.com", "/overview"],
    ["https://evil.com", "/overview"],
    ["/\\evil.com", "/overview"],
    ["/login", "/overview"],
    ["/api/stock/csv", "/overview"],
    ["", "/overview"],
  ])("%s → %s", (input, out) => expect(safeNext(input)).toBe(out));
});

describe("вход без Google — только в разработке", () => {
  it("в production не работает никогда", () => {
    expect(devBypassEmail(env({ NODE_ENV: "production", AUTH_DEV_BYPASS_EMAIL: "a@maximumstores.online" }))).toBeNull();
  });
  it("в разработке — только рабочая почта", () => {
    expect(devBypassEmail(env({ NODE_ENV: "development", AUTH_DEV_BYPASS_EMAIL: "a@maximumstores.online" }))).toBe("a@maximumstores.online");
    expect(devBypassEmail(env({ NODE_ENV: "development", AUTH_DEV_BYPASS_EMAIL: "a@gmail.com" }))).toBeNull();
  });
});

describe("журнал входов", () => {
  it("одна строка JSON с event = studio_login, кто, когда, результат", () => {
    const spy = vi.spyOn(console, "log").mockImplementation(() => {});
    writeLoginEvent(loginEvent("denied", "name@gmail.com", "wrong_domain", new Date("2026-11-18T10:00:00Z")));
    const line = JSON.parse(spy.mock.calls[0][0] as string);
    expect(line).toMatchObject({
      event: "studio_login",
      result: "denied",
      email: "name@gmail.com",
      reason: "wrong_domain",
      at: "2026-11-18T10:00:00.000Z",
      severity: "WARNING",
    });
    spy.mockRestore();
  });
});
