import { NextResponse, type NextFetchEvent, type NextRequest } from "next/server";
import { auth } from "@/auth";
import { allowedDomain, isAllowedEmail } from "@/lib/auth/domain";
import { devBypassEmail } from "@/lib/auth/dev";
import { publicHeaders, publicOrigin } from "@/lib/auth/origin";

/**
 * Первый барьер: без входа — на /login, API — 401.
 * Страницы и API дополнительно проверяют вход сами (requireUser / currentUser):
 * proxy — не единственная защита.
 *
 * Для всех запросов хост и протокол в заголовках заменяются проверенными
 * (lib/auth/origin.ts): кнопки «Войти» и «Выйти» (server actions) строят по ним
 * адрес входа, и человек остаётся на том адресе студии, с которого пришёл.
 */

// открыто без входа: страница входа, сам вход Google, проверка живости
const OPEN = ["/login", "/api/auth", "/api/health"];
const isOpen = (p: string) => OPEN.some((o) => p === o || p.startsWith(`${o}/`));

function pass(req: NextRequest): NextResponse {
  const headers = publicHeaders(req.headers);
  return headers ? NextResponse.next({ request: { headers } }) : NextResponse.next();
}

const withAuth = auth((req) => {
  if (devBypassEmail()) return pass(req);
  const email = req.auth?.user?.email;
  if (email && isAllowedEmail(email, allowedDomain())) return pass(req);

  const { pathname, search } = req.nextUrl;
  if (pathname.startsWith("/api/")) {
    return NextResponse.json({ error: "unauthorized" }, { status: 401 });
  }
  const url = new URL("/login", publicOrigin(req.headers) ?? req.nextUrl.origin);
  if (pathname !== "/") url.searchParams.set("next", `${pathname}${search}`);
  return NextResponse.redirect(url);
});

export default function proxy(req: NextRequest, ev: NextFetchEvent) {
  if (isOpen(req.nextUrl.pathname)) return pass(req);
  return withAuth(req, ev as never);
}

export const config = {
  // статика и иконки вкладки — без proxy (иконка нужна и на странице входа); остальное — через него
  // (открытые адреса — см. OPEN)
  matcher: ["/((?!_next/static|_next/image|favicon.ico|icon.svg|apple-icon.png).*)"],
};
