import NextAuth, { type NextAuthConfig } from "next-auth";
import Google from "next-auth/providers/google";
import { allowedDomain, checkAccess, isAllowedEmail, type GoogleProfileLike } from "@/lib/auth/domain";
import { loginEvent, writeLoginEvent } from "@/lib/auth/journal";

/**
 * Вход в студию: Google, только почты рабочего домена (как в hub).
 *
 * Переменные (значения секретов — в Secret Manager, в коде только имена):
 *   AUTH_SECRET            ключ подписи cookie сессии            (секрет studio-auth-secret)
 *   AUTH_GOOGLE_ID         Client ID OAuth-клиента studio          (не секрет)
 *   AUTH_GOOGLE_SECRET     Client secret OAuth-клиента studio      (секрет studio-google-client-secret)
 *   AUTH_TRUST_HOST        true — на Cloud Run
 *   STUDIO_HOSTS           адреса студии через запятую (lib/auth/origin.ts)
 *   STUDIO_ALLOWED_DOMAIN  по умолчанию maximumstores.online
 */

export const SESSION_HOURS = 12;

export const authConfig: NextAuthConfig = {
  providers: [
    Google({
      authorization: { params: { hd: allowedDomain(), prompt: "select_account" } },
    }),
  ],
  session: { strategy: "jwt", maxAge: SESSION_HOURS * 3600 },
  pages: { signIn: "/login", error: "/login" },
  callbacks: {
    signIn({ profile }) {
      const d = checkAccess(profile as GoogleProfileLike, allowedDomain());
      if (d.allowed) {
        writeLoginEvent(loginEvent("allowed", d.email));
        return true;
      }
      writeLoginEvent(loginEvent("denied", d.email, d.reason));
      return false;
    },
    jwt({ token }) {
      if (!isAllowedEmail(token.email, allowedDomain())) return null;
      return token;
    },
    session({ session }) {
      return session;
    },
  },
};

export const { handlers, auth, signIn, signOut } = NextAuth(authConfig);
