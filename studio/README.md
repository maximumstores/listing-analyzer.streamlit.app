# Content Studio

Анализ и контент листингов Amazon по всем нашим ASIN. Адрес: `https://studio.maximumstores.online`.
Заменяет старый Streamlit-анализатор (корень этого репо) — разделы переезжают по одному,
план — `docs/plan/studio-move.md`. Стандарт платформы — `PLATFORM.md` в репо `maximumstoresonline/hub`.

- Стек как у hub: Next.js, вход Google по рабочей почте (Auth.js), Cloud Run `europe-west1`, проект `reorder-497714`.
- Дизайн — макет «Content Studio — дизайн дашборда» (`app/globals.css`).
- Каждый вход — строка `studio_login` в логе Cloud Run.

## Локально

```bash
cd studio
npm ci --ignore-scripts
cp .env.example .env.local   # AUTH_DEV_BYPASS_EMAIL — вход без Google, только в npm run dev
npm run dev
```

Проверки: `npm run lint`, `npm run typecheck`, `npm test`, `npm run build`.

## Облако — что сделать один раз (владелец проекта)

Номер проекта `539448833932`. Всё по образцу hub (`docs/deploy.md` и `docs/auth.md` в репо hub).

1. **Учётка сервиса** `studio-run@reorder-497714.iam.gserviceaccount.com`: `roles/bigquery.jobUser` на проект.
   Права на данные — в шаге «Данные» (набор `studio_mart`), сейчас не нужны.
2. **Учётка выката** `studio-deployer@…`: на проект `Cloud Run Developer`, `Artifact Registry Writer`, `Logs Writer`;
   на учётку `studio-run@` — `Service Account User`.
3. **Artifact Registry:** репозиторий `studio`, Docker, регион `europe-west1`, Cleanup — оставлять 5 последних.
4. **OAuth-клиент** (APIs & Services → Credentials → OAuth client ID, Web application), имя `studio`.
   Authorized JavaScript origins: `https://studio.maximumstores.online`.
   Authorized redirect URIs: `https://studio.maximumstores.online/api/auth/callback/google`.
   После первого выката добавить в оба списка адрес `https://studio-539448833932.europe-west1.run.app`
   (и …`/api/auth/callback/google`) и дописать его в `_STUDIO_HOSTS` в `cloudbuild.studio.yaml`.
5. **Client ID** клиента вписать в `_AUTH_GOOGLE_ID` в `cloudbuild.studio.yaml` (это не секрет) — PR.
6. **Секреты** в Secret Manager: `studio-auth-secret` (`openssl rand -base64 32`),
   `studio-google-client-secret` (Client secret из шага 4). На каждом: доступ `studio-run@`, роль `Secret Manager Secret Accessor`.
7. **Триггер** Cloud Build `studio-main`: репозиторий `maximumstores/listing-analyzer.streamlit.app`
   (подключить через Cloud Build GitHub App), Push to branch `^main$`, файл `cloudbuild.studio.yaml`,
   Included files: `studio/**`, `cloudbuild.studio.yaml`; учётка — `studio-deployer@`.
8. **Первый выкат:** Triggers → `studio-main` → Run.
9. **Открыть сервис:** Cloud Run → `studio` → Security → Allow unauthenticated invocations
   (вход проверяет само приложение, как у hub). До этого — 403, это ожидаемо.
10. **Домен:** Cloud Run → Domain mappings → `studio.maximumstores.online` → сервис `studio`;
    DNS-запись (CNAME) прописывает тот, кто ведёт DNS `maximumstores.online`.

## После выката — проверить

1. Cloud Build: билд `studio-main` зелёный (`check-config`, `build`, `push`, `deploy`).
2. `https://studio.maximumstores.online/api/health` отдаёт версию.
3. В инкогнито `/overview` → экран входа; рабочая почта → «Обзор»; личный gmail → «Доступ закрыт».
4. Cloud Run → `studio` → Logs: нет ERROR, есть `studio_login` (allowed и denied).
