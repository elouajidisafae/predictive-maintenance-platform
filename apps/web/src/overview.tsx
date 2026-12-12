import { useEffect, useState } from "react"
import { Predictions } from "./predictions"
import { Activity, ArrowDownRight, ArrowRight, Database, Gauge, Layers3, Waves } from "lucide-react"
import { datasets, formatValue, labels, number, type Dataset, type Result } from "./benchmarks"

const catalogue = {
  FD001: { train: [100, 20631], test: [100, 13096], conditions: 1, faults: 1 },
  FD002: { train: [260, 53759], test: [259, 33991], conditions: 6, faults: 1 },
  FD003: { train: [100, 24720], test: [100, 16596], conditions: 1, faults: 2 },
  FD004: { train: [249, 61249], test: [248, 41214], conditions: 6, faults: 2 },
}

type Highlights = { storage?: Result; access?: Result }

function useHighlights(dataset: Dataset) {
  const [data, setData] = useState<Highlights>({})
  useEffect(() => {
    const controller = new AbortController()
    async function load(study: string, key: keyof Highlights) {
      try {
        const response = await fetch(`/api/benchmarks/${study}/${dataset}`, { signal: controller.signal })
        if (!response.ok) return
        const result: Result = await response.json()
        if (!controller.signal.aborted) setData((previous) => ({ ...previous, [key]: result }))
      } catch {
        // The catalogue still works when the benchmark API is unavailable.
      }
    }
    void load("stockage", "storage")
    void load("acces", "access")
    return () => controller.abort()
  }, [dataset])
  return data
}

function HighlightsPanel({ dataset, openBenchmarks }: { dataset: Dataset; openBenchmarks: () => void }) {
  const { storage, access } = useHighlights(dataset)
  const formats = storage?.summaries.filter((row) => row.metrics.bytes !== undefined)
    .sort((a, b) => b.metrics.bytes! - a.metrics.bytes!) ?? []
  const hbase = access?.summaries.find((row) => row.format === "hbase")?.metrics.point_ms
  const parquet = access?.summaries.find((row) => row.format === "parquet")?.metrics.point_ms

  return <section className="dash-panel">
    <div className="dash-panel-title"><div><h2>Empreinte de stockage</h2><p>Taille sur HDFS · {dataset} · entraînement</p></div><Database size={19} aria-hidden /></div>
    {formats.length ? (
      <div className="storage-bars">{formats.map((row) => <div key={row.format} className="storage-row">
        <span>{labels[row.format]}</span>
        <div className="storage-track" aria-hidden="true"><div style={{ width: `${100 * row.metrics.bytes! / formats[0].metrics.bytes!}%` }} /></div>
        <strong>{formatValue(row.metrics.bytes!, "bytes")}</strong>
      </div>)}</div>
    ) : <p className="quiet-state">Mesures de stockage indisponibles.</p>}
    {hbase !== undefined && parquet !== undefined && (
      <div className="insight"><ArrowDownRight size={19} aria-hidden /><span>Lecture d’un cycle</span><strong>HBase {formatValue(hbase, "point_ms")}</strong><span>Parquet {formatValue(parquet, "point_ms")}</span></div>
    )}
    <button className="text-action" onClick={openBenchmarks}>Voir les benchmarks <ArrowRight size={16} aria-hidden /></button>
  </section>
}

export function Overview({ onOpen }: { onOpen: (page: "engines" | "fleet" | "benchmarks", dataset: Dataset) => void }) {
  const [dataset, setDataset] = useState<Dataset>("FD001")
  const data = catalogue[dataset]
  return <main className="workspace">
    <header className="topbar"><span>Tableau de bord</span><span className="topbar-source"><Activity size={15} aria-hidden /> NASA C-MAPSS</span></header>
    <div className="content overview">
      <section className="hero overview-hero">
        <div><h1>Vue d’ensemble</h1><p>Explorez les trajectoires des moteurs et les performances du pipeline Big Data.</p></div>
        <label className="filter">Jeu de données
          <select value={dataset} onChange={(event) => setDataset(event.target.value as Dataset)}>
            {datasets.map((name) => <option key={name}>{name}</option>)}
          </select>
        </label>
      </section>
      <div className="stats overview-stats">
        <div><span className="stat-icon"><Layers3 size={18} aria-hidden /></span><span>Moteurs dans le jeu</span><strong>{number.format(data.train[0] + data.test[0])}</strong><small>{data.train[0]} entraînement · {data.test[0]} test</small></div>
        <div><span className="stat-icon"><Waves size={18} aria-hidden /></span><span>Cycles enregistrés</span><strong>{number.format(data.train[1] + data.test[1])}</strong><small>Entraînement et test</small></div>
        <div><span className="stat-icon"><Gauge size={18} aria-hidden /></span><span>Conditions de fonctionnement</span><strong>{data.conditions}</strong><small>{data.faults} {data.faults === 1 ? "mode de dégradation" : "modes de dégradation"}</small></div>
      </div>
      <Predictions dataset={dataset} view="overview" />
      <div className="overview-grid">
        <HighlightsPanel key={dataset} dataset={dataset} openBenchmarks={() => onOpen("benchmarks", dataset)} />
        <section className="dash-panel">
          <div className="dash-panel-title"><div><h2>Trajectoires disponibles</h2><p>Cycles observés par groupe</p></div><Waves size={19} aria-hidden /></div>
          <div className="trajectory-track" aria-hidden="true">
            <span style={{ flex: data.train[1] }} /><span style={{ flex: data.test[1] }} />
          </div>
          <div className="trajectory-legend"><span><i /> Entraînement</span><strong>{number.format(data.train[1])}</strong></div>
          <div className="trajectory-legend"><span><i /> Test</span><strong>{number.format(data.test[1])}</strong></div>
          <p className="trajectory-note">L’entraînement suit les moteurs jusqu’à la panne. Le test s’arrête avant la panne, au dernier cycle observé.</p>
          <button className="text-action" onClick={() => onOpen("engines", dataset)}>Explorer un moteur <ArrowRight size={16} aria-hidden /></button>
        </section>
      </div>
      <button className="dash-panel fleet-shortcut" onClick={() => onOpen("fleet", dataset)}>
        <span className="stat-icon"><Layers3 size={20} aria-hidden /></span>
        <span><strong>Analyse de flotte</strong><small>Comparer les mesures et suivre les moteurs présents à chaque cycle.</small></span>
        <ArrowRight size={19} aria-hidden />
      </button>
    </div>
  </main>
}
