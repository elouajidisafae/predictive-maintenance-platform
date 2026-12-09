import { useApi } from "./use-api"
import { useState } from "react"
import { datasets, formatValue, labels, metrics, number, type Dataset, type Metric, type Result, type Study } from "./benchmarks"

function ComparisonTable({ result, url, metric, first, second }: { result: Result; url: string; metric: Metric; first: Dataset; second: Dataset }) {
  const { data, error } = useApi<Result>(url)
  if (error) return <p className="status" role="alert">{error}</p>
  if (!data) return <p className="status" role="status">Chargement des résultats à comparer…</p>
  return <div className="table-scroll">
    <table>
      <thead><tr><th>Format</th><th>Facteur</th><th>Lignes {first}</th><th>{first}</th><th>Lignes {second}</th><th>{second}</th></tr></thead>
      <tbody>{result.summaries.map((row) => {
        const other = data.summaries.find((item) => item.format === row.format && item.factor === row.factor)
        const left = row.metrics[metric]
        const right = other?.metrics[metric]
        return <tr key={`${row.format}/${row.factor}`}>
          <th scope="row">{labels[row.format] ?? row.format}</th><td>×{row.factor}</td>
          <td>{number.format(row.rows)}</td><td>{left === undefined ? "—" : formatValue(left, metric)}</td>
          <td>{other ? number.format(other.rows) : "—"}</td><td>{right === undefined ? "—" : formatValue(right, metric)}</td>
        </tr>
      })}</tbody>
    </table>
  </div>
}

export function DatasetComparison({ result, study, metric, dataset }: { result: Result; study: Study; metric: Metric; dataset: Dataset }) {
  const [other, setOther] = useState<Dataset | "">("")
  const url = `/api/benchmarks/${study}/${other}`
  return <section className="panel">
    <div className="panel-header">
      <div><h2>Comparer deux jeux de données</h2><p>{metrics[metric].label} · médianes. Les jeux peuvent avoir des volumes différents.</p></div>
      <label className="filter">Comparer {dataset} avec
        <select value={other} onChange={(event) => setOther(event.target.value as Dataset | "")}>
          <option value="">Choisir un jeu</option>
          {datasets.filter((item) => item !== dataset).map((item) => <option key={item}>{item}</option>)}
        </select>
      </label>
    </div>
    {other && <ComparisonTable key={url} result={result} url={url} metric={metric} first={dataset} second={other} />}
  </section>
}
