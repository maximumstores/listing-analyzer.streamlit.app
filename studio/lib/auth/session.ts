import "server-only";
import { redirect } from "next/navigation";
import { auth } from "@/auth";
import { devBypassEmail } from "./dev";
import { allowedDomain, isAllowedEmail } from "./domain";

export type StudioUser = { email: string; name: string | null };

/** Текущий пользователь или null. */
export async function currentUser(): Promise<StudioUser | null> {
  const dev = devBypassEmail();
  if (dev) return { email: dev, name: "dev" };
  const s = await auth();
  const email = s?.user?.email ?? null;
  if (!email || !isAllowedEmail(email, allowedDomain())) return null;
  return { email, name: s?.user?.name ?? null };
}

/** Для страниц: без входа — на /login. */
export async function requireUser(): Promise<StudioUser> {
  const u = await currentUser();
  if (!u) redirect("/login");
  return u;
}
