import { useEffect, useRef, useState } from "react"
import { getInstanceByDom, init, use } from "echarts/core"
import { LineChart } from "echarts/charts"
import { AriaComponent, GridComponent, TooltipComponent } from "echarts/components"
import { CanvasRenderer } from "echarts/renderers"
import { Pause, Play, RotateCcw } from "lucide-react"
import { Button } from "./components/ui/button"
import { datasets, number, type Dataset } from "./benchmarks"

use([LineChart, AriaComponent, GridComponent, TooltipComponent, CanvasRenderer])

type Split = "train" | "test"
type Catalog = { engines: number[]; sensors: string[] }
type Reading = { cycle: number; value: number }

function useApi<T>(url: string) {
  const [data, setData] = useState<T>()
  const [error, setError] = useState("")
  useEffect(() => {
    const controller = new AbortController()
    fetch(url, { signal: controller.signal })
      .then(async (response) => {
        if (response.ok) return response.json() as Promise<T>
        const body = await response.json().catch(() => null)
        throw new Error(typeof body?.detail === "string" ? body.detail : "Impossible de charger l’historique.")
      })
      .then((value) => {
        if (!controller.signal.aborted) setData(value)
      })
      .catch((failure: unknown) => {
        if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "Impossible de charger l’historique.")
      })
    return () => controller.abort()
  }, [url])
  return { data, error }
}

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

function History({ url, sensor }: { url: string; sensor: string }) {
  const { data, error } = useApi<Reading[]>(url)
  const [index, setIndex] = useState(0)
  const [playing, setPlaying] = useState(false)
  const lastIndex = (data?.length ?? 0) - 1

  useEffect(() => {
    if (!playing || index >= lastIndex) return
    const timer = window.setTimeout(() => {
      const next = index + 1
      setIndex(next)
      if (next === lastIndex) setPlaying(false)
    }, 500)
    return () => window.clearTimeout(timer)
  }, [playing, index, lastIndex])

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
        <div className="panel-header"><div><h2 id="sensor-chart-title">Capteur {sensor.split("_")[1]}</h2><p>Évolution de la valeur observée</p></div></div>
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

function EngineSelection({ url }: { url: string }) {
  const { data, error } = useApi<Catalog>(url)
  const [selectedEngine, setSelectedEngine] = useState<number>()
  const [sensor, setSensor] = useState("sensor_2")
  if (error) return <p role="alert" className="status">{error}</p>
  if (!data) return <p role="status" className="status">Chargement des moteurs…</p>
  if (!data.engines.length) return <p role="status" className="status">Aucun moteur disponible pour cette sélection.</p>
  const engine = selectedEngine ?? data.engines[0]
  const history = `${url}/${engine}/${sensor}`
  return (
    <>
      <div className="panel engine-filters">
        <label className="filter">Moteur
          <select value={engine} onChange={(event) => setSelectedEngine(Number(event.target.value))}>
            {data.engines.map((id) => <option value={id} key={id}>{id}</option>)}
          </select>
        </label>
        <label className="filter">Capteur
          <select value={sensor} onChange={(event) => setSensor(event.target.value)}>
            {data.sensors.map((key) => <option value={key} key={key}>Capteur {key.split("_")[1]}</option>)}
          </select>
        </label>
      </div>
      <History key={history} url={history} sensor={sensor} />
    </>
  )
}

export function EngineExplorer() {
  const [dataset, setDataset] = useState<Dataset>("FD001")
  const [split, setSplit] = useState<Split>("train")
  const url = `/api/engines/${dataset}/${split}`
  return (
    <main>
      <header className="topbar">Engine Explorer</header>
      <div className="content">
        <section className="hero">
          <div><h1>Historique moteur</h1><p>Explorez les mesures NASA C-MAPSS pour chaque moteur, cycle par cycle.</p></div>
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
        <EngineSelection key={url} url={url} />
      </div>
    </main>
  )
}
