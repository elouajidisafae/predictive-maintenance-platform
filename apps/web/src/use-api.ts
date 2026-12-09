import { useEffect, useState } from "react"

export function useApi<T>(url: string) {
  const [data, setData] = useState<T>()
  const [error, setError] = useState("")
  useEffect(() => {
    const controller = new AbortController()
    fetch(url, { signal: controller.signal })
      .then(async (response) => {
        if (response.ok) return response.json() as Promise<T>
        const body = await response.json().catch(() => null)
        throw new Error(typeof body?.detail === "string" ? body.detail : "Impossible de charger les données.")
      })
      .then((value) => {
        if (!controller.signal.aborted) setData(value)
      })
      .catch((failure: unknown) => {
        if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "Impossible de charger les données.")
      })
    return () => controller.abort()
  }, [url])
  return { data, error }
}
