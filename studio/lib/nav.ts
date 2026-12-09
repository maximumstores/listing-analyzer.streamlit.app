/**
 * Меню студии — по макету «Content Studio — дизайн дашборда».
 * ready: false — раздел ещё не перенесён из старого анализатора, в меню виден как «скоро».
 */
export type NavItem = { href: string; label: string; icon: IconName; ready: boolean };

export type IconName =
  | "grid" | "search" | "check" | "photo" | "aplus" | "flame" | "alert" | "download" | "dollar" | "chart";

export const NAV: NavItem[] = [
  { href: "/overview", label: "Обзор", icon: "grid", ready: true },
  { href: "/analysis", label: "Анализ", icon: "search", ready: false },
  { href: "/review", label: "Ревью", icon: "check", ready: false },
  { href: "/photos", label: "Фото", icon: "photo", ready: false },
  { href: "/aplus", label: "A+ контент", icon: "aplus", ready: false },
  { href: "/niche", label: "Топ ниши", icon: "flame", ready: false },
  { href: "/monitoring", label: "Мониторинг", icon: "alert", ready: false },
  { href: "/export", label: "Экспорт", icon: "download", ready: false },
  { href: "/costs", label: "Расходы", icon: "dollar", ready: false },
  { href: "/activity", label: "Активность", icon: "chart", ready: false },
];

/** Блок «Другие продукты»: первая ссылка — хаб (PLATFORM.md, шаг 9). */
export const OTHER_PRODUCTS = [
  { href: "https://hub.maximumstores.online", label: "Maximum Hub" },
  { href: "https://merino-listings.maximumstores.online", label: "Merino Listings" },
];
