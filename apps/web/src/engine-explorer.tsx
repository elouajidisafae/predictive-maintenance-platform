import { useApi } from "./use-api"
import { Predictions } from "./predictions"
import { useEffect, useRef, useState } from "react"
import { getInstanceByDom, init, use } from "echarts/core"
import { LineChart } from "echarts/charts"
import { AriaComponent, DataZoomComponent, GridComponent, TooltipComponent } from "echarts/components"
import { CanvasRenderer } from "echarts/renderers"
import { Pause, Play, RotateCcw } from "lucide-react"
import { Button } from "./components/ui/button"
import { datasets, number, type Dataset } from "./benchmarks"

use([LineChart, AriaComponent, DataZoomComponent, GridComponent, TooltipComponent, CanvasRenderer])

export type Split = "train" | "test"
export type Catalog = { engines: number[]; sensors: string[] }
type Reading = { cycle: number; value: number }


function SensorChart({ readings, index }: { readings: Reading[]; index: number }) {
  const element = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const host = element.current
    if (!host) return
    const chart = init(host)
    chart.setOption({
      animation: false,
      aria: { enabled: true },
      grid: { left: 72, right: 36, top: 28, bottom: 48 },
      tooltip: { trigger: "axis", valueFormatter: (value: number) => number.format(value) },
      dataZoom: [{ type: "inside", filterMode: "none", zoomOnMouseWheel: "ctrl", moveOnMouseMove: true }],
      xAxis: { type: "value", name: "Cycle", nameLocation: "middle", nameGap: 25, min: "dataMin", max: "dataMax", minInterval: 1 },
      yAxis: { type: "value", scale: true, axisLabel: { formatter: (value: number) => number.format(value) } },
      series: [{
        id: "history",
        name: "Trajectoire complète",
        type: "line",
        data: readings.map(({ cycle, value }) => [cycle, value]),
        showSymbol: false,
        silent: true,
        tooltip: { show: false },
        lineStyle: { color: "#FFC1D1", width: 3 },
        itemStyle: { color: "#FFC1D1" },
      }, {
        id: "progress",
        name: "Cycles parcourus",
        type: "line",
        showSymbol: false,
        lineStyle: { color: "#BD2854", width: 3 },
        itemStyle: { color: "#BD2854" },
        z: 3,
      }, {
        id: "cursor",
        name: "Cycle courant",
        type: "line",
        showSymbol: true,
        symbol: "circle",
        symbolSize: 11,
        itemStyle: { color: "#FF567D", borderColor: "#5A2A36", borderWidth: 2 },
        z: 4,
      }],
    })
    const observer = new ResizeObserver(() => chart.resize())
    observer.observe(host)
    return () => {
      observer.disconnect()
      chart.dispose()
    }
  }, [readings])

  useEffect(() => {
    if (!element.current) return
    const current = readings[index]
    getInstanceByDom(element.current)?.setOption({
      series: [
        { id: "progress", data: readings.slice(0, index + 1).map(({ cycle, value }) => [cycle, value]) },
        { id: "cursor", data: [[current.cycle, current.value]] },
      ],
    })
  }, [readings, index])

  return <div ref={element} className="h-80 w-full" aria-label={`Courbe des mesures — cycle courant ${readings[index].cycle}`} />
}

export function signalLabel(sensor: string) {
  return sensor.startsWith("sensor_") ? `Capteur ${sensor.split("_")[1]}` : `Réglage opérationnel ${sensor.split("_")[2]}`
}

function History({ url, sensor, engine }: { url: string; sensor: string; engine: number }) {
  const { data, error } = useApi<Reading[]>(url)
  const [index, setIndex] = useState(0)
  const [playing, setPlaying] = useState(false)
  const [speed, setSpeed] = useState(1)
  const lastIndex = (data?.length ?? 0) - 1

  useEffect(() => {
    if (!playing || index >= lastIndex) return
    const timer = window.setTimeout(() => {
      const next = index + 1
      setIndex(next)
      if (next === lastIndex) setPlaying(false)
    }, 500 / speed)
    return () => window.clearTimeout(timer)
  }, [playing, index, lastIndex, speed])

  if (error) return <p role="alert" className="status">{error}</p>
  if (!data) return <p role="status" className="status">Chargement des cycles…</p>
  if (!data.length) return <p role="status" className="status">Aucune mesure pour ce moteur.</p>
  const current = data[index]
  return (
    <>
      <div className="stats">
        <div><span>Cycles disponibles</span><strong>{number.format(data.length)}</strong></div>
        <div><span>Cycle sélectionné</span><strong>{number.format(current.cycle)}</strong></div>
        <div><span>Valeur observée</span><strong>{number.format(current.value)}</strong></div>
      </div>
      <section className="panel" aria-labelledby="sensor-chart-title">
        <div className="panel-header"><div><h2 id="sensor-chart-title">{signalLabel(sensor)}</h2><p>Moteur {engine} · Ctrl + molette pour zoomer sur les cycles</p></div></div>
        <SensorChart readings={data} index={index} />
        <label className="flex items-center gap-3 px-5 pb-3 text-sm">
          <progress className="w-full max-w-52 accent-[var(--rose-strong)]" value={index + 1} max={data.length} />
          {number.format(index + 1)} / {number.format(data.length)} cycles
        </label>
        <div className="flex flex-wrap gap-2 px-5 pb-3" role="group" aria-label="Lecture de la trajectoire">
          <Button disabled={playing || lastIndex < 1 || index === lastIndex} onClick={() => setPlaying(true)}>
            <Play size={16} aria-hidden /> Play
          </Button>
          <Button variant="outline" disabled={!playing} onClick={() => setPlaying(false)}>
            <Pause size={16} aria-hidden /> Pause
          </Button>
          <Button variant="outline" disabled={index === 0 && !playing} onClick={() => {
            setPlaying(false)
            setIndex(0)
          }}>
            <RotateCcw size={16} aria-hidden /> Reset
          </Button>
          <label className="filter playback-speed">Vitesse
            <select value={speed} onChange={(event) => setSpeed(Number(event.target.value))}>
              <option value={0.5}>×0,5</option><option value={1}>×1</option><option value={2}>×2</option><option value={4}>×4</option>
            </select>
          </label>
        </div>
        <label className="filter cycle-range">Parcourir les cycles
          <input type="range" min={0} max={lastIndex} value={index} aria-valuetext={`Cycle ${current.cycle}`}
            disabled={lastIndex < 1} onChange={(event) => {
              setPlaying(false)
              setIndex(event.target.valueAsNumber)
            }} />
        </label>
      </section>
    </>
  )
}

function EngineSelection({ url, dataset, split }: { url: string; dataset: Dataset; split: Split }) {
  const { data, error } = useApi<Catalog>(url)
  const [selectedEngine, setSelectedEngine] = useState<number>()
  const [sensor, setSensor] = useState("sensor_2")
  const [comparisonEngine, setComparisonEngine] = useState("")
  const [comparisonSignal, setComparisonSignal] = useState("")
  const [showCorrelation, setShowCorrelation] = useState(false)
  if (error) return <p role="alert" className="status">{error}</p>
  if (!data) return <p role="status" className="status">Chargement des moteurs…</p>
  if (!data.engines.length) return <p role="status" className="status">Aucun moteur disponible pour cette sélection.</p>
  const engine = selectedEngine ?? data.engines[0]
  const history = `${url}/${engine}/${sensor}`
  return (
    <>
      <div className="panel engine-filters">
        <label className="filter">Moteur
          <select value={engine} onChange={(event) => { setSelectedEngine(Number(event.target.value)); setComparisonEngine("") }}>
            {data.engines.map((id) => <option value={id} key={id}>{id}</option>)}
          </select>
        </label>
        <label className="filter">Capteur
          <select value={sensor} onChange={(event) => setSensor(event.target.value)}>
            {data.sensors.map((key) => <option value={key} key={key}>{signalLabel(key)}</option>)}
          </select>
        </label>
        <label className="filter">Comparer avec un moteur
          <select value={comparisonEngine} onChange={(event) => setComparisonEngine(event.target.value)}>
            <option value="">Aucun</option>
            {data.engines.filter((id) => id !== engine).map((id) => <option value={id} key={id}>{id}</option>)}
          </select>
        </label>
        <label className="filter">Comparer avec un signal
          <select value={comparisonSignal} onChange={(event) => setComparisonSignal(event.target.value)}>
            <option value="">Aucun</option>
            {data.sensors.map((key) => <option value={key} key={key}>{signalLabel(key)}</option>)}
          </select>
        </label>
      </div>
      {split === "test" && <Predictions dataset={dataset} view="history" engine={engine} />}
      <History key={history} url={history} sensor={sensor} engine={engine} />
      <section className="panel">
        <div className="panel-header"><div><h2>Corrélation des signaux</h2><p>Identifier quels capteurs évoluent ensemble sur ce moteur.</p></div>
          <Button variant="outline" aria-expanded={showCorrelation} onClick={() => setShowCorrelation((value) => !value)}>
            {showCorrelation ? "Masquer la matrice" : "Afficher la matrice"}
          </Button>
        </div>
        {showCorrelation && <CorrelationView key={`${url}/${engine}`} url={`${url.replace("/engines/", "/correlations/")}/${engine}`} />}
      </section>
      {(comparisonEngine || comparisonSignal) && <SignalComparison key={`${history}/${comparisonEngine}/${comparisonSignal}`} url={`${url}/${comparisonEngine || engine}/${comparisonSignal || sensor}`} sensor={comparisonSignal || sensor} engine={Number(comparisonEngine || engine)} />}
    </>
  )
}

function CorrelationView({ url }: { url: string }) {
  const { data, error } = useApi<{ signals: string[]; values: (number | null)[][] }>(url)
  if (error) return <p role="alert" className="status">{error}</p>
  if (!data) return <p role="status" className="status">Calcul de la matrice…</p>
  const shortLabel = (key: string) => key.startsWith("sensor_") ? `C${key.split("_")[1]}` : `R${key.split("_")[2]}`
  return <>
    <p className="px-5 pb-3 text-sm">Pearson · bleu-vert pour −1, rose pour +1. Un tiret indique une corrélation indéfinie.</p>
    <div className="table-scroll correlation-table">
      <table>
        <thead><tr><th scope="col">Signal</th>{data.signals.map((key) => <th scope="col" title={signalLabel(key)} key={key}>{shortLabel(key)}</th>)}</tr></thead>
        <tbody>{data.signals.map((key, i) => <tr key={key}>
          <th scope="row" title={signalLabel(key)}>{shortLabel(key)}</th>
          {data.values[i].map((value, j) => <td key={data.signals[j]}
            style={value === null ? undefined : { backgroundColor: `color-mix(in srgb, ${value < 0 ? "#57B0A8" : "#EE79A6"} ${Math.round(Math.abs(value) * 85)}%, white)` }}>
            {value === null ? "—" : number.format(value)}
          </td>)}
        </tr>)}</tbody>
      </table>
    </div>
  </>
}

function SignalComparison({ url, sensor, engine }: { url: string; sensor: string; engine: number }) {
  const { data, error } = useApi<Reading[]>(url)
  if (error) return <p className="status" role="alert">{error}</p>
  if (!data?.length) return <p className="status" role="status">Chargement de la courbe de comparaison…</p>
  const values = data.map((row) => row.value)
  return <section className="panel">
    <div className="panel-header"><div><h2>Comparaison · moteur {engine} · {signalLabel(sensor)}</h2><p>Min {number.format(Math.min(...values))} · Moyenne {number.format(values.reduce((sum, value) => sum + value, 0) / values.length)} · Max {number.format(Math.max(...values))}</p></div></div>
    <SensorChart readings={data} index={data.length - 1} />
  </section>
}

export function EngineExplorer({ initialDataset }: { initialDataset: Dataset }) {
  const [dataset, setDataset] = useState<Dataset>(initialDataset)
  const [split, setSplit] = useState<Split>("test")
  const url = `/api/engines/${dataset}/${split}`
  return (
    <main className="workspace">
      <header className="topbar">Engine Explorer</header>
      <div className="content">
        <section className="hero">
          <div><h1>Historique des capteurs</h1><p>Comparez les signaux, puis rejouez les mesures au fil des cycles.</p></div>
          <div className="engine-filters">
            <label className="filter">Jeu de données
              <select value={dataset} onChange={(event) => setDataset(event.target.value as Dataset)}>
                {datasets.map((name) => <option key={name}>{name}</option>)}
              </select>
            </label>
            <label className="filter">Trajectoires
              <select value={split} onChange={(event) => setSplit(event.target.value as Split)}>
                <option value="train">Entraînement</option>
                <option value="test">Test</option>
              </select>
            </label>
          </div>
        </section>
        <div className="context-strip">
          <strong>{split === "train" ? "Trajectoire jusqu’à la panne" : "Trajectoire observée avant la panne"}</strong>
          <span>{split === "train" ? "Ces cycles servent à comprendre la dégradation et à préparer l’entraînement." : "Le dernier cycle affiché est le dernier cycle mesuré, avant le point où la durée de vie restante est évaluée."}</span>
        </div>
        <EngineSelection key={url} url={url} dataset={dataset} split={split} />
      </div>
    </main>
  )
}
