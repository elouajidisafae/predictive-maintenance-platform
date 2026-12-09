import { useEffect, useRef } from "react"
import { init, use, type ComposeOption } from "echarts/core"
import { BarChart, LineChart, type BarSeriesOption, type LineSeriesOption } from "echarts/charts"
import { GridComponent, LegendComponent, TooltipComponent, AriaComponent, type GridComponentOption, type LegendComponentOption, type TooltipComponentOption, type AriaComponentOption } from "echarts/components"
import { CanvasRenderer } from "echarts/renderers"
import { colors, formatValue, labels, metrics, number, type Metric, type Result, type Study } from "./benchmarks"

use([BarChart, LineChart, GridComponent, LegendComponent, TooltipComponent, AriaComponent, CanvasRenderer])

type Option = ComposeOption<BarSeriesOption | LineSeriesOption | GridComponentOption | LegendComponentOption | TooltipComponentOption | AriaComponentOption>

export function BenchmarkChart({ result, study, metric }: { result: Result; study: Study; metric: Metric }) {
  const element = useRef<HTMLDivElement>(null)

  useEffect(() => {
    const host = element.current
    if (!host) return
    const chart = init(host)
    const scale = study === "scalabilite"
    const factors = [...new Set(result.summaries.map((item) => item.factor))]
    const formats = [...new Set(result.summaries.map((item) => item.format))]
    const unitScale = metric === "bytes" ? 1_000_000 : 1
    const option: Option = {
      aria: { enabled: true },
      grid: { left: 62, right: 30, bottom: scale ? 66 : 42, top: 28 },
      tooltip: {
        trigger: "axis",
        valueFormatter: (value) => typeof value === "number" ? formatValue(value, metric) : "",
      },
      legend: { show: scale, bottom: 3, textStyle: { color: "#76525D" } },
      xAxis: {
        type: "category",
        data: scale ? factors.map((factor) => `${number.format(result.summaries.find((row) => row.factor === factor)!.rows)} lignes`) : formats.map((format) => labels[format] ?? format),
        axisTick: { show: false },
        axisLine: { lineStyle: { color: "#D6A9B7" } },
        axisLabel: { color: "#76525D", hideOverlap: true },
      },
      yAxis: {
        type: "value",
        name: metric === "bytes" ? "Mo" : metrics[metric].unit,
        nameTextStyle: { color: "#76525D" },
        axisLabel: { color: "#76525D", formatter: (value: number) => number.format(value / unitScale) },
        splitLine: { lineStyle: { color: "#F0CDD7", type: "dashed" } },
      },
      series: scale ? formats.map((format): LineSeriesOption => ({
        type: "line",
        name: labels[format] ?? format,
        symbolSize: 9,
        lineStyle: { width: 3 },
        itemStyle: { color: colors[format] },
        data: factors.map((factor) => result.summaries.find((row) => row.factor === factor && row.format === format)?.metrics[metric] ?? "-"),
      })) : [{
        type: "bar",
        barMaxWidth: 80,
        data: formats.map((format) => ({
          value: result.summaries.find((row) => row.format === format)?.metrics[metric] ?? "-",
          itemStyle: { color: colors[format], borderRadius: [6, 6, 0, 0] },
        })),
      }],
    }
    chart.setOption(option)
    const observer = new ResizeObserver(() => chart.resize())
    observer.observe(host)
    return () => {
      observer.disconnect()
      chart.dispose()
    }
  }, [result, study, metric])

  return <div className="h-72 w-full" ref={element} aria-label={`Graphique des médianes — ${metrics[metric].label}`} />
}
