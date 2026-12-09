import pkg from "@/package.json";
import { appVersion } from "@/lib/version";

/** Проверка живости: версия и короткий коммит. Без входа, без данных. */
export const dynamic = "force-dynamic";

export function GET() {
  return Response.json(
    { version: appVersion(), release: pkg.version },
    { headers: { "Cache-Control": "no-store" } },
  );
}
