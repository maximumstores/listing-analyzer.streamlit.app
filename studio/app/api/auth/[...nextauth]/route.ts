import { NextRequest } from "next/server";
import { handlers } from "@/auth";
import { publicHeaders, publicUrl } from "@/lib/auth/origin";

/**
 * Вход Google. Запрос приводим к адресу, с которого пришёл человек
 * (lib/auth/origin.ts): от него Auth.js строит ссылку возврата и адрес после выхода.
 */
function onPublicOrigin(req: NextRequest): NextRequest {
  const url = publicUrl(req.url, req.headers);
  const headers = publicHeaders(req.headers);
  if (!url || !headers) return req;
  // duplex: "half" — нужно Node, чтобы передать тело POST как поток
  const init = { method: req.method, headers, body: req.body, duplex: "half" };
  return new NextRequest(url, init as ConstructorParameters<typeof NextRequest>[1]);
}

export const GET = (req: NextRequest) => handlers.GET(onPublicOrigin(req));
export const POST = (req: NextRequest) => handlers.POST(onPublicOrigin(req));
