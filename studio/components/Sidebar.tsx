"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { NAV, OTHER_PRODUCTS } from "@/lib/nav";
import { Icon } from "./Icon";

type Props = { email: string; release: string; signOut: () => Promise<void> };

export function Sidebar({ email, release, signOut }: Props) {
  const path = usePathname();
  return (
    <nav aria-label="Разделы" className="side">
      <div className="side__brand">
        <span className="side__logo" aria-hidden="true">CS</span>
        <span className="side__names">
          <span className="side__title">Content Studio</span>
          <span className="side__sub">Merino.tech</span>
        </span>
      </div>

      <ul className="side__list">
        {NAV.map((n) => {
          const active = path === n.href || path.startsWith(`${n.href}/`);
          return (
            <li key={n.href}>
              {n.ready ? (
                <Link href={n.href} className={`side__item${active ? " side__item--active" : ""}`} aria-current={active ? "page" : undefined}>
                  <Icon name={n.icon} />
                  {n.label}
                </Link>
              ) : (
                <span className="side__item side__item--soon" aria-disabled="true">
                  <Icon name={n.icon} />
                  {n.label}
                  <span className="side__soon">скоро</span>
                </span>
              )}
            </li>
          );
        })}
      </ul>

      <div className="side__other">
        <span className="side__caption">Другие продукты</span>
        {OTHER_PRODUCTS.map((p) => (
          <a key={p.href} href={p.href} className="side__link">
            {p.label} ↗
          </a>
        ))}
      </div>

      <div className="side__foot">
        <span className="side__caption">AI</span>
        <span>● Google Vertex AI</span>
        <span className="side__user" title={email}>{email}</span>
        <form action={signOut}>
          <button type="submit" className="side__out">Выйти</button>
        </form>
        <span className="side__ver">v{release}</span>
      </div>
    </nav>
  );
}
