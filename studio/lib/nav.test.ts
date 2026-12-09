import { describe, expect, it } from "vitest";
import { NAV, OTHER_PRODUCTS } from "./nav";

describe("меню студии", () => {
  it("первый раздел — Обзор, и он готов", () => {
    expect(NAV[0]).toMatchObject({ href: "/overview", ready: true });
  });
  it("адреса разделов не повторяются", () => {
    expect(new Set(NAV.map((n) => n.href)).size).toBe(NAV.length);
  });
  it("в «Других продуктах» первая ссылка — хаб", () => {
    expect(OTHER_PRODUCTS[0].href).toBe("https://hub.maximumstores.online");
  });
});
