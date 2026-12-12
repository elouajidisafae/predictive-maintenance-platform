import { useApi } from "./use-api"
import { Predictions } from "./predictions"
import { useEffect, useRef, useState } from "react"
import { getInstanceByDom, init, use } from "echarts/core"
import { LineChart } from "echarts/charts"
import { AriaComponent, GridComponent, LegendComponent, TooltipComponent } from "echarts/components"
import { CanvasRenderer } from "echarts/renderers"
import { Pause, Play, RotateCcw } from "lucide-react"
import { datasets, number, type Dataset } from "./benchmarks"
import { signalLabel, type Catalog, type Split } from "./engine-explorer"
import { Button } from "./components/ui/button"

use([LineChart, AriaComponent, GridComponent, LegendComponent, TooltipComponent, CanvasRenderer])

type Summary = { mean: number; minimum: number; maximum: number }
type FleetCycle = Summary & { cycle: number; engines: number }
type FleetData = { rows: number; engines: (Summary & { engine_id: number; cycles: number })[]; timeline: FleetCycle[] }

const fleetSeries = [
  { key: "maximum", label: "Maximum", color: "#8662A8" },
  { key: "mean", label: "Moyenne", color: "#BD2854" },
  { key: "minimum", label: "Minimum", color: "#287D79" },
] as const

function FleetChart({ rows, index }: { rows: FleetCycle[]; index: number }) {
  const element = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const host = element.current
    if (!host) return
    const chart = init(host)
    const low = Math.min(...rows.map((row) => row.minimum))
    const high = Math.max(...rows.map((row) => row.maximum))
    chart.setOption({
      animation: false,
      aria: { enabled: true },
      legend: { bottom: 2 },
      grid: { left: 65, right: 30, top: 28, bottom: 62 },
      tooltip: { trigger: "axis", valueFormatter: (value: number) => number.format(value) },
      xAxis: { type: "value", name: "Cycle", nameLocation: "middle", nameGap: 25, min: rows[0].cycle, max: rows.at(-1)!.cycle, minInterval: 1 },
      yAxis: { type: "value", min: low === high ? undefined : low, max: low === high ? undefined : high, scale: true },
      series: fleetSeries.map(({ key, label, color }) => ({
        id: key, name: label, type: "line", showSymbol: false,
        itemStyle: { color }, lineStyle: { width: 2.5, color },
      })),
    })
    const observer = new ResizeObserver(() => chart.resize())
    observer.observe(host)
    return () => { observer.disconnect(); chart.dispose() }
  }, [rows])
  useEffect(() => {
    if (!element.current) return
    const visible = rows.slice(0, index + 1)
    getInstanceByDom(element.current)?.setOption({
      series: fleetSeries.map(({ key }) => ({ id: key, data: visible.map((row) => [row.cycle, row[key]]) })),
    })
  }, [rows, index])
  return <div className="h-80 w-full" ref={element} />
}

function FleetResults({ data }: { data: FleetData }) {
  const last = data.timeline.length - 1
  const [position, setPosition] = useState(last)
  const [playing, setPlaying] = useState(false)
  useEffect(() => {
    if (!playing || position >= last) return
    const timer = window.setTimeout(() => {
      setPosition(position + 1)
      if (position + 1 === last) setPlaying(false)
    }, 500)
    return () => window.clearTimeout(timer)
  }, [playing, position, last])
  if (last < 0) return <p className="status">Aucune mesure pour cette sélection.</p>
  const current = data.timeline[position]
  return <>
    <div className="stats">
      <div><span>Moteurs sélectionnés</span><strong>{number.format(data.engines.length)}</strong></div>
      <div><span>Lignes dans la sélection</span><strong>{number.format(data.rows)}</strong></div>
      <div><span>Moteurs observés au cycle {current.cycle}</span><strong>{number.format(current.engines)}</strong></div>
    </div>
    <section className="panel" aria-labelledby="fleet-chart">
      <div className="panel-header"><div><h2 id="fleet-chart">Évolution du signal dans la flotte</h2><p>Statistiques des moteurs disposant d’une mesure à chaque cycle</p></div></div>
      <FleetChart rows={data.timeline} index={position} />
      <div className="flex flex-wrap gap-2 px-5 pb-3" role="group" aria-label="Lecture de la flotte">
        <Button disabled={playing || last === 0} onClick={() => { if (position === last) setPosition(0); setPlaying(true) }}><Play size={16} aria-hidden /> Play</Button>
        <Button variant="outline" disabled={!playing} onClick={() => setPlaying(false)}><Pause size={16} aria-hidden /> Pause</Button>
        <Button variant="outline" onClick={() => { setPlaying(false); setPosition(0) }}><RotateCcw size={16} aria-hidden /> Reset</Button>
      </div>
      <label className="filter cycle-range">Cycle {number.format(current.cycle)}
        <input type="range" min="0" max={last} value={position} disabled={last < 1}
          onChange={(event) => { setPlaying(false); setPosition(event.target.valueAsNumber) }} />
      </label>
    </section>
    <section className="panel">
      <div className="panel-header"><div><h2>Statistiques par moteur</h2><p>Ensemble des cycles disponibles pour la sélection</p></div></div>
      <div className="table-scroll fleet-table"><table>
        <thead><tr><th>Moteur</th><th>Cycles</th><th>Moyenne</th><th>Min</th><th>Max</th></tr></thead>
        <tbody>{data.engines.map((engine) => <tr key={engine.engine_id}>
          <th scope="row">{engine.engine_id}</th><td>{number.format(engine.cycles)}</td>
          <td>{number.format(engine.mean)}</td><td>{number.format(engine.minimum)}</td><td>{number.format(engine.maximum)}</td>
        </tr>)}</tbody>
      </table></div>
    </section>
  </>
}

function FleetDataView({ url }: { url: string }) {
  const { data, error } = useApi<FleetData>(url)
  if (error) return <p className="status" role="alert">{error}</p>
  if (!data) return <p className="status" role="status">Calcul des statistiques de la flotte…</p>
  return <FleetResults data={data} />
}

function FleetSelection({ dataset, split }: { dataset: Dataset; split: Split }) {
  const { data, error } = useApi<Catalog>(`/api/engines/${dataset}/${split}`)
  const [signal, setSignal] = useState("sensor_2")
  const [subset, setSubset] = useState(false)
  const [selection, setSelection] = useState<string[]>([])
  if (error) return <p className="status" role="alert">{error}</p>
  if (!data) return <p className="status" role="status">Chargement des moteurs…</p>
  const params = new URLSearchParams()
  if (subset) selection.forEach((engine) => params.append("engine_id", engine))
  const url = `/api/fleet/${dataset}/${split}/${signal}?${params}`
  return <>
    <div className="panel engine-filters">
      <label className="filter">Signal
        <select value={signal} onChange={(event) => setSignal(event.target.value)}>
          {data.sensors.map((key) => <option key={key} value={key}>{signalLabel(key)}</option>)}
        </select>
      </label>
      <label className="filter">Périmètre
        <select value={subset ? "selected" : "all"} onChange={(event) => setSubset(event.target.value === "selected")}>
          <option value="all">Flotte entière</option><option value="selected">Moteurs sélectionnés</option>
        </select>
      </label>
      {subset && <label className="filter">Moteurs (Ctrl ou Cmd pour plusieurs)
        <select multiple size={4} value={selection} onChange={(event) => setSelection(Array.from(event.target.selectedOptions, (option) => option.value))}>
          {data.engines.map((engine) => <option value={engine} key={engine}>Moteur {engine}</option>)}
        </select>
      </label>}
    </div>
    {split === "test" && (!subset || selection.length > 0) &&
      <Predictions dataset={dataset} view="fleet" selected={subset ? selection.map(Number) : undefined} />}
    {subset && !selection.length ? <p className="status">Sélectionnez au moins un moteur.</p> : <FleetDataView key={url} url={url} />}
  </>
}

export function FleetExplorer({ initialDataset }: { initialDataset: Dataset }) {
  const [dataset, setDataset] = useState(initialDataset)
  const [split, setSplit] = useState<Split>("test")
  return <main className="workspace">
    <header className="topbar">Analyse de flotte</header>
    <div className="content">
      <section className="hero">
        <div><h1>Analyse de flotte</h1><p>Comparez les mesures entre moteurs et rejouez leur évolution agrégée, cycle par cycle.</p></div>
        <div className="engine-filters">
          <label className="filter">Jeu de données
            <select value={dataset} onChange={(event) => setDataset(event.target.value as Dataset)}>
              {datasets.map((name) => <option key={name}>{name}</option>)}
            </select>
          </label>
          <label className="filter">Trajectoires
            <select value={split} onChange={(event) => setSplit(event.target.value as Split)}>
              <option value="train">Entraînement</option><option value="test">Test</option>
            </select>
          </label>
        </div>
      </section>
      <FleetSelection key={`${dataset}/${split}`} dataset={dataset} split={split} />
    </div>
  </main>
}
