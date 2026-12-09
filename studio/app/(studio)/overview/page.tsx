import type { Metadata } from "next";

export const metadata: Metadata = { title: "Обзор" };

const MARKETS = ["US", "CA", "UK", "DE", "FR", "IT", "ES"];

/**
 * Обзор — каркас по макету. Данных пока нет: витрина `studio_mart` и архив анализов
 * подключаются следующим шагом (docs/plan/studio-move.md, шаг 3–4).
 * Правило платформы: экран показывает дату данных; пока данных нет — пишем это прямо.
 */
export default function OverviewPage() {
  const kpis = [
    { label: "На ревью", hint: "черновиков ждут утверждения" },
    { label: "Утверждено", hint: "листингов (модели × рынки)" },
    { label: "Блокирующие ошибки", hint: "стоп-листы, лимиты, факты" },
    { label: "Средняя оценка", hint: "по последним анализам" },
  ];
  return (
    <div className="page">
      <header className="page__head">
        <div>
          <span className="page__kicker">Каталог · {MARKETS.length} рынков</span>
          <h1>Обзор контента</h1>
        </div>
        <span className="badge badge--muted">Данные: ещё не подключены</span>
      </header>

      <section aria-label="Сводка" className="kpis">
        {kpis.map((k) => (
          <div key={k.label} className="card kpi">
            <span className="kpi__label">{k.label}</span>
            <span className="kpi__value">—</span>
            <span className="kpi__hint">{k.hint}</span>
          </div>
        ))}
      </section>

      <div className="cols">
        <section aria-label="Модели по рынкам" className="card table-card">
          <div className="table-card__head">
            <h2>Модели × рынки</h2>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th scope="col">Модель</th>
                  <th scope="col">Оценка</th>
                  {MARKETS.map((m) => (
                    <th key={m} scope="col" className="c">{m}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td colSpan={MARKETS.length + 2} className="empty">
                    Здесь появятся все наши ASIN с последней оценкой листинга — после подключения данных.
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </section>

        <aside className="aside">
          <section className="card">
            <h2>Требует внимания</h2>
            <p className="muted">Листинги с низкой оценкой и просадкой против прошлого анализа появятся здесь.</p>
          </section>
          <section className="card card--dark">
            <span className="muted-dark">Расход AI за месяц</span>
            <span className="kpi__value">—</span>
            <span className="muted-dark">Google Vertex AI · модель под задачу</span>
          </section>
        </aside>
      </div>
    </div>
  );
}
