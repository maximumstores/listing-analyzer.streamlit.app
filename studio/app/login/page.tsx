import type { Metadata } from "next";
import { redirect } from "next/navigation";
import { SESSION_HOURS } from "@/auth";
import { safeNext } from "@/lib/auth/dev";
import { allowedDomain } from "@/lib/auth/domain";
import { currentUser } from "@/lib/auth/session";
import { signInWithGoogle } from "./actions";

export const metadata: Metadata = { title: "Вход" };
export const dynamic = "force-dynamic";

type Search = Record<string, string | string[] | undefined>;
const first = (v: string | string[] | undefined) => (Array.isArray(v) ? v[0] : v);

export default async function LoginPage({ searchParams }: { searchParams: Promise<Search> }) {
  const sp = await searchParams;
  const next = safeNext(first(sp.next));
  if (await currentUser()) redirect(next);

  const error = first(sp.error);
  const denied = error === "AccessDenied";
  const failed = Boolean(error) && !denied;
  const domain = allowedDomain();

  return (
    <div className="login">
      <section className="login__about" aria-label="О студии">
        <div className="side__brand">
          <span className="side__logo" aria-hidden="true">CS</span>
          <span className="side__names">
            <span className="side__title">Content Studio</span>
            <span className="side__sub">Merino.tech</span>
          </span>
        </div>
        <div className="login__pitch">
          <h1>Контент листингов в одном месте</h1>
          <p>Анализ листингов, фото, A+ и ревью по всем нашим ASIN.</p>
        </div>
        <span className="side__sub">Внутренний инструмент Maximum Stores</span>
      </section>

      <main className="login__main">
        <div className="card login__card">
          {denied ? (
            <>
              <span className="badge badge--warn">Доступ закрыт</span>
              <h2>Этот аккаунт не подходит</h2>
              <p className="muted">Студия пускает только рабочую почту <strong>@{domain}</strong>.</p>
              <form action={signInWithGoogle}>
                <input type="hidden" name="next" value={next} />
                <button type="submit" className="btn btn--ghost">Войти другим аккаунтом</button>
              </form>
            </>
          ) : (
            <>
              <h2>Вход</h2>
              <p className="muted">Войдите рабочим аккаунтом Google</p>
              {failed ? <p className="login__error" role="alert">Не удалось войти. Попробуйте ещё раз.</p> : null}
              <form action={signInWithGoogle}>
                <input type="hidden" name="next" value={next} />
                <button type="submit" className="btn">Войти через Google</button>
              </form>
              <p className="muted small">Доступ только для почты <strong>@{domain}</strong>. Каждый вход записывается в журнал. Сессия — {SESSION_HOURS} часов.</p>
            </>
          )}
        </div>
      </main>
    </div>
  );
}
