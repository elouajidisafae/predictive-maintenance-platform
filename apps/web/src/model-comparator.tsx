import { useEffect, useRef, useState } from "react"
import { init, use } from "echarts/core"
import { BarChart } from "echarts/charts"
import { AriaComponent, GridComponent, TooltipComponent } from "echarts/components"
import { CanvasRenderer } from "echarts/renderers"
import { datasets, number, type Dataset } from "./benchmarks"

use([BarChart, AriaComponent, GridComponent, TooltipComponent, CanvasRenderer])

const metricLabels: Record<string, string> = {
  rmse: "RMSE (cycles)", mae: "MAE (cycles)", r2: "R²",
  f1: "F1", precision: "Précision", recall: "Rappel", auc: "AUC",
}
const metricOrder = Object.keys(metricLabels)
const format = (value: number) => number.format(value)

type Target = "rul" | "panne_proche"
type Measurement = { evaluation: string; model: string; metric: string; value: number }

function ModelChart({ rows, metric }: { rows: Measurement[]; metric: string }) {
  const element = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const host = element.current
    if (!host) return
    const chart = init(host)
    chart.setOption({
      aria: { enabled: true },
      grid: { containLabel: true, left: 16, right: 28, top: 12, bottom: 20 },
      tooltip: { trigger: "axis", valueFormatter: (value: number) => format(value) },
      xAxis: { type: "value", axisLabel: { formatter: format }, splitLine: { lineStyle: { type: "dashed" } } },
      yAxis: { type: "category", inverse: true, data: rows.map((row) => row.model), axisLabel: { width: 106, overflow: "truncate" } },
      series: [{ type: "bar", name: metricLabels[metric], data: rows.map((row) => row.value), itemStyle: { color: "#BD2854" }, barMaxWidth: 36 }],
    })
    const observer = new ResizeObserver(() => chart.resize())
    observer.observe(host)
    return () => { observer.disconnect(); chart.dispose() }
  }, [rows, metric])
  return <div style={{ height: Math.max(190, rows.length * 45 + 58) }} className="w-full" ref={element} aria-label={`Comparaison ${metricLabels[metric]}`} />
}

function CompareEvaluation({ rows }: { rows: Measurement[] }) {
  const models = [...new Set(rows.map((row) => row.model))]
  const metrics = metricOrder.filter((metric) => rows.some((row) => row.metric === metric))
  const [excluded, setExcluded] = useState<string[]>([])
  const [metric, setMetric] = useState(metrics[0])
  const selected = models.filter((model) => !excluded.includes(model))
  const chartRows = rows.filter((row) => row.metric === metric && selected.includes(row.model))

  return <>
    <section className="panel">
      <div className="panel-header">
        <div><h2>{metricLabels[metric]}</h2><p>{metric === "rmse" || metric === "mae" ? "Plus faible = meilleur" : "Plus élevé = meilleur"}</p></div>
        <label className="filter">Métrique
          <select value={metric} onChange={(event) => setMetric(event.target.value)}>
            {metrics.map((key) => <option value={key} key={key}>{metricLabels[key]}</option>)}
          </select>
        </label>
      </div>
      <fieldset className="flex flex-wrap gap-x-5 gap-y-2 px-5 pb-3">
        <legend className="pb-2 text-sm font-semibold">Modèles</legend>
        {models.map((model) => <label className="flex items-center gap-2 text-sm" key={model}>
          <input type="checkbox" className="accent-[var(--rose-strong)]" checked={!excluded.includes(model)}
            onChange={(event) => {
              const checked = event.target.checked
              setExcluded((values) => checked ? values.filter((item) => item !== model) : [...values, model])
            }} />
          {model}
        </label>)}
      </fieldset>
      {chartRows.length ? <ModelChart rows={chartRows} metric={metric} /> :
        <p className="px-5 pb-5" role="status">{selected.length ? "Aucune valeur pour cette métrique." : "Sélectionnez au moins un modèle."}</p>}
    </section>
    {selected.length > 0 && <section className="panel">
      <div className="panel-header"><h2>Résultats des modèles</h2></div>
      <div className="table-scroll">
        <table>
          <thead><tr><th scope="col">Modèle</th>{metrics.map((key) => <th scope="col" key={key}>{metricLabels[key]}</th>)}</tr></thead>
          <tbody>{selected.map((model) => <tr key={model}>
            <th scope="row">{model}</th>
            {metrics.map((key) => {
              const result = rows.find((row) => row.model === model && row.metric === key)
              return <td key={key}>{result ? format(result.value) : "—"}</td>
            })}
          </tr>)}</tbody>
        </table>
      </div>
    </section>}
  </>
}

function ModelResults({ url }: { url: string }) {
  const [data, setData] = useState<Measurement[]>()
  const [error, setError] = useState("")
  const [evaluation, setEvaluation] = useState("")
  useEffect(() => {
    const controller = new AbortController()
    fetch(url, { signal: controller.signal })
      .then(async (response) => {
        const body = await response.json()
        if (!response.ok) throw new Error(typeof body?.detail === "string" ? body.detail : "Impossible de charger les résultats ML.")
        if (!controller.signal.aborted) setData(body)
      })
      .catch((failure: unknown) => {
        if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "Impossible de charger les résultats ML.")
      })
    return () => controller.abort()
  }, [url])
  if (error) return <p className="status" role="alert">{error}</p>
  if (!data) return <p className="status" role="status">Chargement des résultats…</p>
  if (data.length === 0) return <p className="status" role="status">Résultats ML en attente pour ce jeu et cette cible.</p>

  const evaluations = [...new Set(data.map((item) => item.evaluation))]
  const current = evaluation || evaluations[0]
  return <>
    <div className="panel engine-filters">
      <label className="filter">Évaluation
        <select value={current} onChange={(event) => setEvaluation(event.target.value)}>
          {evaluations.map((name) => <option key={name}>{name}</option>)}
        </select>
      </label>
    </div>
    <CompareEvaluation key={current} rows={data.filter((item) => item.evaluation === current)} />
  </>
}

export function ModelComparator() {
  const [dataset, setDataset] = useState<Dataset>("FD001")
  const [target, setTarget] = useState<Target>("rul")
  const url = `/api/models/${dataset}/${target}`
  return <main>
    <header className="topbar">Model Comparator</header>
    <div className="content">
      <section className="hero">
        <div><h1>Comparaison des modèles</h1><p>Comparez les métriques des modèles Spark ML pour une même évaluation.</p></div>
        <div className="engine-filters">
          <label className="filter">Jeu de données
            <select value={dataset} onChange={(event) => setDataset(event.target.value as Dataset)}>
              {datasets.map((name) => <option key={name}>{name}</option>)}
            </select>
          </label>
          <label className="filter">Cible
            <select value={target} onChange={(event) => setTarget(event.target.value as Target)}>
              <option value="rul">Durée de vie restante</option>
              <option value="panne_proche">Panne proche</option>
            </select>
          </label>
        </div>
      </section>
      <ModelResults key={url} url={url} />
    </div>
  </main>
}
