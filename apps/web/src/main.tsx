import { StrictMode, useEffect, useState } from "react"
import { createRoot } from "react-dom/client"
import { Activity, ArrowRight, ChartNoAxesCombined, Database, Download, Gauge, Layers3, LayoutDashboard, Table2, Waves } from "lucide-react"
import { Button } from "./components/ui/button"
import { BenchmarkChart } from "./benchmark-chart"
import { DerivedChart, MLBenchmarks } from "./benchmark-views"
import { datasets, formatValue, labels, metrics, number, studies, type Dataset, type Metric, type Result, type Study } from "./benchmarks"
import { EngineExplorer } from "./engine-explorer"
import { Overview } from "./overview"
import { FleetExplorer } from "./fleet-explorer"
import { DatasetComparison } from "./dataset-comparison"
import "./style.css"

const navigation = [
  { key: "stockage", icon: Database },
  { key: "acces", icon: Gauge },
  { key: "scalabilite", icon: ChartNoAxesCombined },
] as const

function App() {
  const [tab, setTab] = useState<"Big Data" | "Classification" | "Régression">("Big Data")
  const [active, setActive] = useState<"overview" | "benchmarks" | "engines" | "fleet">("overview")
  const [explorationDataset, setExplorationDataset] = useState<Dataset>("FD001")
  const [study, setStudy] = useState<Study>("stockage")
  const [dataset, setDataset] = useState<Dataset>("FD001")
  const [metric, setMetric] = useState<Metric>("bytes")
  const [result, setResult] = useState<Result>()
  const [error, setError] = useState("")
  const [showRuns, setShowRuns] = useState(false)
  const source = `/api/benchmarks/${study}/${dataset}`
  const view = studies[study]
  const rows = (showRuns ? result?.measurements : result?.summaries) ?? []

  useEffect(() => {
    const controller = new AbortController()
    if (active !== "benchmarks" || tab !== "Big Data") return
    fetch(source, { signal: controller.signal })
      .then((response) => {
        if (!response.ok) throw new Error("Impossible de charger les mesures. Vérifiez que l’API FastAPI est démarrée.")
        return response.json() as Promise<Result>
      })
      .then((data) => { if (!controller.signal.aborted) setResult(data) })
      .catch((failure: unknown) => {
        if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "Impossible de charger les mesures.")
      })
    return () => controller.abort()
  }, [source, active, tab])

  function chooseStudy(next: Study) {
    setActive("benchmarks")
    if (next === study) return
    setResult(undefined)
    setError("")
    setStudy(next)
    setMetric(studies[next].metrics[0])
    setShowRuns(false)
  }

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <span className="brand-icon"><Activity aria-hidden size={22} /></span>
          <div><strong>Maintenance</strong><span>prédictive</span></div>
        </div>
        <nav aria-label="Modules" className="nav">
          <button aria-current={active === "overview" ? "page" : undefined} onClick={() => setActive("overview")}>
            <LayoutDashboard size={18} aria-hidden /> Vue d’ensemble
          </button>
          <button aria-current={active === "engines" ? "page" : undefined} onClick={() => setActive("engines")}>
            <Waves size={18} aria-hidden /> Historique moteur
          </button>
          <button aria-current={active === "fleet" ? "page" : undefined} onClick={() => setActive("fleet")}>
            <Layers3 size={18} aria-hidden /> Analyse de flotte
          </button>
          <button aria-current={active === "benchmarks" ? "page" : undefined} onClick={() => setActive("benchmarks")}>
            <ChartNoAxesCombined size={18} aria-hidden /> Benchmarks
          </button>
        </nav>
        <div className="source-label"><Layers3 size={16} aria-hidden /> NASA C-MAPSS</div>
      </aside>
      {active === "overview" ? <Overview onOpen={(page, selected) => {
        if (page === "benchmarks") {
          setTab("Big Data")
          setResult(undefined)
          setError("")
          setDataset(selected)
        } else {
          setExplorationDataset(selected)
        }
        setActive(page)
      }} /> : active === "engines" ? <EngineExplorer initialDataset={explorationDataset} /> :
        active === "fleet" ? <FleetExplorer initialDataset={explorationDataset} /> : <main className="workspace">
        <header className="topbar">
          <span>Benchmark Explorer <span aria-hidden className="crumb">/</span> {tab === "Big Data" ? view.label : tab}</span>
          {tab === "Big Data" && result && <Button asChild variant="outline" className="whitespace-nowrap"><a href={`${source}/csv`}><Download size={16} aria-hidden /> Exporter le CSV</a></Button>}
        </header>
        <div className="content">
          <section className="hero">
            <div>
              <p className="section-label">Benchmarks · {tab === "Big Data" ? tab : "Spark ML"}</p>
              <h1>{tab === "Big Data" ? view.label : tab}</h1>
              <p>{tab === "Big Data" ? view.description : tab === "Classification" ? "Détection des risques de panne dans les 30 prochains cycles." : "Estimation de la durée de vie restante des moteurs."}</p>
            </div>
            <label className="filter">Jeu de données
              <select value={dataset} onChange={(event) => {
                const next = event.target.value as Dataset
                if (next === dataset) return
                setResult(undefined)
                setError("")
                setDataset(next)
              }}>
                {datasets.map((name) => <option key={name}>{name}</option>)}
              </select>
            </label>
          </section>
          <div className="study-tabs bench-tabs" role="group" aria-label="Types de benchmarks">
            {(["Big Data", "Classification", "Régression"] as const).map(t =>
              <button key={t} aria-pressed={tab === t} onClick={() => setTab(t)}>{t}</button>)}
          </div>
          {tab !== "Big Data" ? <MLBenchmarks key={tab + dataset} dataset={dataset} task={tab}/> : <>
          <div className="study-tabs" role="group" aria-label="Études Big Data">
            {navigation.map(({ key, icon: Icon }) => <button key={key} aria-pressed={study === key} onClick={() => chooseStudy(key)}>
              <Icon size={17} aria-hidden /> {studies[key].label}
            </button>)}
          </div>
          {error && <p role="alert" className="status">{error}</p>}
          {!result && !error && <p role="status" className="status">Chargement des mesures…</p>}
          {result && <>
            <div className="stats">
              <div><span>Lignes au volume d’origine</span><strong>{number.format(result.summaries[0].rows)}</strong></div>
              <div><span>Mesures enregistrées</span><strong>{number.format(result.measurements.length)}</strong></div>
              <div><span>Répétitions par format et volume</span><strong>{result.summaries[0].repetitions}</strong></div>
            </div>
            <section className="panel" aria-labelledby="chart-title">
              <div className="panel-header">
                <div><h2 id="chart-title">{metrics[metric].label}</h2><p>Médiane par format{study === "scalabilite" && " et par volume"}</p></div>
                <label className="metric-filter">Indicateur
                  <select value={metric} onChange={(event) => setMetric(event.target.value as Metric)}>
                    {view.metrics.map((key) => <option value={key} key={key}>{metrics[key].label}</option>)}
                  </select>
                </label>
              </div>
              <BenchmarkChart result={result} study={study} metric={metric} />
            </section>
            <DerivedChart result={result} study={study} />
            <DatasetComparison key={source} result={result} study={study} metric={metric} dataset={dataset} />
            <section className="panel" aria-labelledby="table-title">
              <div className="panel-header">
                <div><h2 id="table-title"><Table2 size={19} aria-hidden /> Résultats détaillés</h2><p>{dataset} <ArrowRight size={12} aria-hidden /> {view.label}</p></div>
                <div className="table-controls" aria-label="Vue du tableau">
                  <Button variant={showRuns ? "ghost" : "default"} aria-pressed={!showRuns} onClick={() => setShowRuns(false)}>Médianes</Button>
                  <Button variant={showRuns ? "default" : "ghost"} aria-pressed={showRuns} onClick={() => setShowRuns(true)}>Répétitions</Button>
                </div>
              </div>
              <div className="table-scroll">
                <table>
                  <thead><tr><th>Format</th>{study === "scalabilite" && <th>Volume</th>}<th>Lignes</th>{showRuns && <th>Essai</th>}
                    {view.metrics.map((key) => <th key={key}>{metrics[key].label}</th>)}</tr></thead>
                  <tbody>
                    {rows.map((row) => <tr key={`${row.format}-${row.factor}-${"repetition" in row ? row.repetition : "median"}`}>
                      <th scope="row">{labels[row.format] ?? row.format}</th>
                      {study === "scalabilite" && <td>×{row.factor}</td>}
                      <td>{number.format(row.rows)}</td>
                      {"repetition" in row && <td>{row.repetition}</td>}
                      {view.metrics.map((key) => <td key={key}>{key === "bytes" ? `${number.format(row.metrics[key]!)} o` : formatValue(row.metrics[key]!, key)}</td>)}
                    </tr>)}
                  </tbody>
                </table>
              </div>
            </section>
          </>}
          </>}
        </div>
      </main>}
    </div>
  )
}

createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>)
