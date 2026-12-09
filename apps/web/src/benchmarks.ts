export const datasets = ["FD001", "FD002", "FD003", "FD004"] as const
export type Dataset = (typeof datasets)[number]
export type Study = "stockage" | "acces" | "scalabilite"

export const studies = {
  stockage: {
    label: "Stockage",
    description: "Comparez le volume stocké et les temps de traitement d’Avro, ORC et Parquet.",
    metrics: ["bytes", "write_ms", "read_ms", "query_ms"],
  },
  acces: {
    label: "Accès ciblés",
    description: "Comparez Parquet et HBase pour lire un cycle, l’historique d’un moteur ou la table entière.",
    metrics: ["point_ms", "history_ms", "write_ms", "full_ms"],
  },
  scalabilite: {
    label: "Scalabilité",
    description: "Suivez les performances de Parquet et HBase lorsque le nombre de cycles augmente.",
    metrics: ["full_ms", "write_ms", "point_ms", "history_ms"],
  },
} as const

export type Metric = (typeof studies)[Study]["metrics"][number]
export const metrics: Record<Metric, { label: string; unit: string }> = {
  bytes: { label: "Taille stockée", unit: "o" },
  write_ms: { label: "Écriture", unit: "ms" },
  read_ms: { label: "Lecture complète", unit: "ms" },
  query_ms: { label: "Requête SQL", unit: "ms" },
  point_ms: { label: "Lecture d’un cycle", unit: "ms" },
  history_ms: { label: "Historique d’un moteur", unit: "ms" },
  full_ms: { label: "Lecture complète", unit: "ms" },
}

export type Observation = {
  factor: number
  format: string
  rows: number
  metrics: Partial<Record<Metric, number>>
}
export type Result = {
  measurements: (Observation & { repetition: number })[]
  summaries: (Observation & { repetitions: number })[]
}
export const labels: Record<string, string> = { avro: "Avro", orc: "ORC", parquet: "Parquet", hbase: "HBase" }
export const colors: Record<string, string> = { avro: "#24544c", orc: "#9cabb0", parquet: "#c04a24", hbase: "#24544c" }
export const number = new Intl.NumberFormat("fr-FR", { maximumFractionDigits: 3 })

export function formatValue(value: number, metric: Metric) {
  if (metric === "bytes" && value >= 1_000_000) return `${number.format(value / 1_000_000)} Mo`
  if (metric === "bytes" && value >= 1_000) return `${number.format(value / 1_000)} ko`
  return `${number.format(value)} ${metrics[metric].unit}`
}
