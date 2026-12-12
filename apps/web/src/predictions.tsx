import { useEffect, useRef, useState } from "react"
import { init, use, type EChartsCoreOption } from "echarts/core"
import { LineChart, BarChart, PieChart } from "echarts/charts"
import { GridComponent, TooltipComponent, LegendComponent, MarkLineComponent, AriaComponent } from "echarts/components"
import { CanvasRenderer } from "echarts/renderers"
import { ArrowRight, Database, FileText, Cpu, Layers3, ChartColumn } from "lucide-react"
import { useApi } from "./use-api"
import { Button } from "./components/ui/button"

use([LineChart, BarChart, PieChart, GridComponent, TooltipComponent, LegendComponent, MarkLineComponent, AriaComponent, CanvasRenderer])

type View = "overview" | "fleet" | "history"
type Engine = { engine_id: number; cycle: number; rul_predicted: number; probability: number; critical: boolean }
type Fleet = { engines: Engine[]; mean_rul: number; critical: number; features: number; models: number }
type History = { threshold: number; cycles: { cycle: number; rul_actual: number; rul_predicted: number; probability: number }[] }
const rose = "#bd2854", teal = "#167d79", ink = "#5a2a36"
const fmt = (v: number) => v.toLocaleString("fr-FR", { maximumFractionDigits: 2 })
const percent = (v: number) => fmt(v * 100) + " %"

export function Plot({ title, note, option }: { title: string; note: string; option: EChartsCoreOption }) {
  const ref = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const chart = init(ref.current!)
    chart.setOption({ aria: { enabled: true }, textStyle: { color: ink }, tooltip: { trigger: "axis", confine: true },
      grid: { top: 34, right: 26, bottom: 24, left: 18, containLabel: true }, ...option })
    const observer = new ResizeObserver(() => chart.resize())
    observer.observe(ref.current!)
    return () => { observer.disconnect(); chart.dispose() }
  }, [option])
  return <section className="dash-panel">
    <div className="dash-panel-title"><div><h2>{title}</h2><p>{note}</p></div></div>
    <div className="ml-plot" ref={ref} />
  </section>
}

function OverviewResults({ data }: { data: Fleet }) {
  const total = data.engines.length
  const steps = [
    [FileText, "NASA", "Capteurs"], [Database, "HDFS · Hive", "Parquet"],
    [Cpu, "Spark ML", "Inférence"], [Layers3, "Hive", "Résultats"],
    [Database, "PostgreSQL", "JDBC"], [ChartColumn, "FastAPI", "React"],
  ] as const
  return <>
    <div className="stats ml-stats">
      <div><span>RUL moyenne prédite</span><strong>{fmt(data.mean_rul)}</strong><small>cycles restants</small></div>
      <div><span>Moteurs prédits critiques</span><strong style={{ color: rose }}>{data.critical} / {total}</strong><small>au dernier cycle</small></div>
      <div><span>Variables explicatives</span><strong>{data.features ?? "—"}</strong><small>après enrichissement</small></div>
      <div><span>Modèles dans HDFS</span><strong>{data.models}</strong><small>tous jeux · deux tâches</small></div>
    </div>
    <div className="ml-grid">
      <Plot title="Risque de panne à 30 cycles" note="Classes prédites sur le test NASA" option={{
        tooltip: { trigger: "item", formatter: "{b} · {c} ({d} %)" },
        legend: { bottom: 0 }, color: [rose, "#8ed2c9"],
        series: [{ type: "pie", radius: ["54%", "76%"], center: ["50%", "44%"],
          label: { position: "inside", formatter: "{c}", color: "#31121e", fontWeight: 700 },
          itemStyle: { borderColor: "#fff", borderWidth: 3 },
          data: [{ name: "Critiques", value: data.critical, label: { color: "white" } },
            { name: "Non critiques", value: total - data.critical }] }],
      }} />
      <section className="dash-panel">
        <div className="dash-panel-title"><div><h2>Pipeline Big Data</h2><p>Des cycles observés aux prédictions affichées</p></div></div>
        <ol className="ml-flow">{steps.map(([Icon, label, detail], i) =>
          <li key={label}><Icon size={20} aria-hidden /><b>{label}</b><small>{detail}</small>
            {i < steps.length - 1 && <ArrowRight className="ml-arrow" size={16} aria-hidden />}</li>)}</ol>
        <div className="sensor-flow" aria-label="Accès ciblé aux historiques des capteurs">
          <span>Parquet · export Spark</span><ArrowRight size={16} aria-hidden />
          <b>HBase</b><ArrowRight size={16} aria-hidden /><span>FastAPI · Historique moteur</span>
        </div>
      </section>
    </div>
  </>
}

function FleetResults({ data, selected }: { data: Pick<Fleet, "engines">; selected?: number[] }) {
  const engines = selected ? data.engines.filter(e => selected.includes(e.engine_id)) : data.engines
  if (!engines.length) return <p className="status">Sélectionnez au moins un moteur.</p>
  const first = Math.floor(engines[0].rul_predicted / 20)
  const bins = Array(Math.floor(engines[engines.length - 1].rul_predicted / 20) - first + 1).fill(0)
  for (const e of engines) bins[Math.floor(e.rul_predicted / 20) - first]++
  const top = engines.slice(0, 10)
  return <>
    <div className="ml-grid">
      <Plot title="Distribution de la RUL prédite" note="Nombre de moteurs par tranche de 20 cycles" option={{
        xAxis: { type: "category", data: bins.map((_, i) => (first + i) * 20 + " à <" + (first + i + 1) * 20) },
        yAxis: { type: "value", minInterval: 1 }, series: [{ type: "bar", data: bins, barCategoryGap: "4%", color: teal }],
      }}/>
      <Plot title="RUL les plus faibles" note={"Les " + top.length + " premiers moteurs · cycles restants"} option={{
        grid: { left: 52, right: 55, top: 10, bottom: 30 },
        yAxis: { type: "category", inverse: true, data: top.map(e => "M" + e.engine_id) },
        xAxis: { type: "value" }, series: [{ type: "bar", color: rose, data: top.map(e => +e.rul_predicted.toFixed(2)),
          label: { show: true, position: "right" }, barMaxWidth: 14 }],
      }}/>
    </div>
    <section className="panel">
      <div className="panel-header"><div><h2>Prédictions · {engines.length} moteurs</h2>
        <p>Dernier cycle observé · tri par RUL croissante. Les estimations négatives sont conservées.</p></div></div>
      <div className="table-scroll ml-table"><table><thead><tr>
        {["Moteur", "Cycle", "RUL prédite", "Probabilité", "Alerte prédite"].map(k => <th key={k}>{k}</th>)}
      </tr></thead><tbody>{engines.map(e => <tr key={e.engine_id}>
        <td>M{e.engine_id}</td><td>{e.cycle}</td><td>{fmt(e.rul_predicted)}</td><td>{percent(e.probability)}</td>
        <td><b style={{ color: e.critical ? rose : teal }}>{e.critical ? "Critique" : "Non critique"}</b></td>
      </tr>)}</tbody></table></div>
    </section>
  </>
}

function Curves({ data }: { data: History }) {
  const xAxis = { type: "category", boundaryGap: false, data: data.cycles.map(c => "Cycle " + c.cycle) }
  const line = (name: string, values: number[], color: string, limit?: number) => ({
    type: "line", name, color, data: values, showSymbol: false, lineStyle: { width: 2 },
    markLine: limit === undefined ? undefined : { silent: true, symbol: "none", label: { show: false },
      lineStyle: { color: ink, type: "dashed" }, data: [{ yAxis: limit }] },
  })
  return <div className="ml-grid">
    <Plot title="Durée de vie restante" note="En cycles · repère à 30 cycles" option={{
      legend: { top: 0 }, xAxis, yAxis: { type: "value", max: (v: { max: number }) => Math.max(35, Math.ceil(v.max)) },
      series: [line("Réelle", data.cycles.map(c => c.rul_actual), teal, 30),
        line("Prédite", data.cycles.map(c => +c.rul_predicted.toFixed(2)), rose)],
    }}/>
    <Plot title="Probabilité de panne" note={"Horizon 30 cycles · alerte au-dessus de " + percent(data.threshold)} option={{
      xAxis, yAxis: { type: "value", min: 0, max: 100, axisLabel: { formatter: "{value} %" } },
      series: [line("Risque (%)", data.cycles.map(c => +(100 * c.probability).toFixed(3)), rose, data.threshold * 100)],
    }}/>
  </div>
}

function Results({ url, view, selected }: { url: string; view: View; selected?: number[] }) {
  const { data, error } = useApi<Fleet | History>(url)
  if (error) return <p role="alert" className="status">{error}</p>
  if (!data) return <p className="status">Lecture des prédictions…</p>
  if ("cycles" in data) return <Curves data={data} />
  return view === "overview" ? <OverviewResults data={data}/> : <FleetResults data={data} selected={selected}/>
}

export function Predictions({ dataset, view, engine, selected }: {
  dataset: string; view: View; engine?: number; selected?: number[]
}) {
  const [approach, setApproach] = useState("B")
  const [batch, setBatch] = useState<Engine[] | null>(null)
  const [busy, setBusy] = useState(false)
  const [failure, setFailure] = useState("")
  async function launch() {
    setBusy(true)
    setFailure("")
    try {
      const response = await fetch("/api/ml/batch/" + dataset + "?approach=" + approach,
        { method: "POST", headers: { "X-Fleet-Action": "score" } })
      const result = await response.json()
      if (!response.ok) throw new Error(result.detail)
      setBatch((result.rows as Engine[]).sort((a,b) => a.rul_predicted - b.rul_predicted || a.engine_id - b.engine_id))
    } catch (error) {
      setFailure(error instanceof Error ? error.message : "Service Spark indisponible")
    } finally { setBusy(false) }
  }
  const history = view === "history"
  const url = (history ? "/api/ml/history/" + dataset + "/" + engine : "/api/ml/fleet/" + dataset) + "?approach=" + approach
  return <section className="ml-section">
    <div className="ml-heading"><div><h2>{history ? "Historique prédictif · M" + engine : "Prédictions de flotte"}</h2>
      <p>{dataset} · {history ? "Inférence par cycle · modèles HDFS sauvegardés" : batch ? "Nouvelle inférence Spark ML · modèles HDFS" : "Test NASA · résultats historiques"}</p></div>
      <label className="filter">Approche
        <select disabled={busy} value={approach} onChange={e => { setBatch(null); setFailure(""); setApproach(e.target.value) }}>
          <option value="B">Globale</option><option value="A">Spécialisée</option>
        </select>
      </label>
    </div>
    {view === "fleet" && <div className="flex flex-wrap items-center gap-3">
      <Button disabled={busy} onClick={launch}>{busy ? "Inférence en cours…" : "Lancer le traitement Spark ML"}</Button>
      {batch && <Button disabled={busy} variant="outline" onClick={() => setBatch(null)}>Retour aux résultats historiques</Button>}
      <small role="status">Lot complet de test · le filtre moteurs limite uniquement l’affichage.</small>
      {failure && <p role="alert">{failure}</p>}
    </div>}
    {batch ? <FleetResults data={{ engines: batch }} selected={selected}/> : <Results key={url} url={url} view={view} selected={selected}/>}
  </section>
}
