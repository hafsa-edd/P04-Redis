import { useCallback, useEffect, useRef, useState } from 'react'

/**
 * Appelle `fetcher` au montage puis toutes les `interval` ms (0 = pas de rafraîchissement).
 * Retourne { data, error, loading, refreshing, refresh }.
 *
 * - `refresh()` lance toujours une nouvelle requête et renvoie une promesse qui
 *   ne rejette jamais : { ok, data, error }.
 * - Seule la réponse de la requête la plus récente est appliquée : une réponse
 *   plus ancienne arrivée en retard (polling + clic manuel) n'écrase jamais
 *   des données plus fraîches.
 * - Le polling automatique saute un tick si une requête est déjà en cours.
 */
export function usePolling(fetcher, interval = 0, deps = []) {
  const [data, setData] = useState(null)
  const [error, setError] = useState(null)
  const [loading, setLoading] = useState(true)
  const [refreshing, setRefreshing] = useState(false)
  const fetcherRef = useRef(fetcher)
  fetcherRef.current = fetcher
  const seqRef = useRef(0) // numéro de la dernière requête lancée
  const pendingRef = useRef(0) // nombre de requêtes en vol
  const mountedRef = useRef(true)

  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
    }
  }, [])

  const refresh = useCallback(async () => {
    const seq = ++seqRef.current
    pendingRef.current += 1
    setRefreshing(true)
    let result
    try {
      const d = await fetcherRef.current()
      result = { ok: true, data: d, error: null }
    } catch (e) {
      result = { ok: false, data: null, error: e }
    } finally {
      pendingRef.current -= 1
    }
    if (!mountedRef.current) return result
    if (seq === seqRef.current) {
      // Réponse la plus récente : on l'applique
      if (result.ok) {
        setData(result.data)
        setError(null)
      } else {
        setError(result.error)
      }
      setLoading(false)
    }
    if (pendingRef.current === 0) setRefreshing(false)
    return result
  }, [])

  useEffect(() => {
    setLoading(true)
    refresh()
    if (!interval) return undefined
    const t = setInterval(() => {
      if (!document.hidden && pendingRef.current === 0) refresh()
    }, interval)
    return () => clearInterval(t)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [interval, refresh, ...deps])

  return { data, error, loading, refreshing, refresh }
}
