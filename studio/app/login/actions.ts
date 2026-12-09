"use server";

import { signIn, signOut } from "@/auth";
import { safeNext } from "@/lib/auth/dev";

/** «Войти через Google». next — куда вернуть после входа (только внутри hub). */
export async function signInWithGoogle(formData: FormData) {
  const next = safeNext(String(formData.get("next") ?? ""));
  await signIn("google", { redirectTo: next });
}

/** «Выйти». */
export async function signOutAction() {
  await signOut({ redirectTo: "/login" });
}
