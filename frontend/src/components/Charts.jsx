import { useEffect, useRef, useState } from 'react'

// Graphiques SVG légers (sans dépendance) alimentés par les données de l'API.

const COLORS = {
  PENDING: 'var(--c-pending)',
  PROCESSING: 'var(--c-processing)',
  COMPLETED: 'var(--c-completed)',
  FAILED: 'var(--c-failed)',
}

export function DonutChart({ stats }) {
  const keys = ['PENDING', 'PROCESSING', 'COMPLETED', 'FAILED']
  const total = keys.reduce((s, k) => s + (stats?.[k] || 0), 0)
  const R = 54
  const C = 2 * Math.PI * R
  let offset = 0
  return (
    <div className="donut-wrap">
      <svg viewBox="0 0 140 140" className="donut" role="img" aria-label="Répartition des statuts">
        <circle cx="70" cy="70" r={R} fill="none" stroke="var(--border)" strokeWidth="16" />
        {total > 0 &&
          keys.map((k) => {
            const len = (C * (stats[k] || 0)) / total
            const el = (
              <circle key={k} cx="70" cy="70" r={R} fill="none" stroke={COLORS[k]} strokeWidth="16"
                strokeDasharray={`${len} ${C - len}`} strokeDashoffset={-offset} transform="rotate(-90 70 70)">
                <title>{`${k} : ${stats[k]}`}</title>
              </circle>
            )
            offset += len
            return el
          })}
        <text x="70" y="66" textAnchor="middle" className="donut-total">{total}</text>
        <text x="70" y="84" textAnchor="middle" className="donut-sub">tâches</text>
      </svg>
      <ul className="legend">
        {keys.map((k) => (
          <li key={k}>
            <span className="swatch" style={{ background: COLORS[k] }} />
            {k}
            <strong>{stats?.[k] ?? 0}</strong>
          </li>
        ))}
      </ul>
    </div>
  )
}

function useElementSize() {
  const ref = useRef(null)
  const [size, setSize] = useState({ width: 0, height: 0 })
  useEffect(() => {
    const el = ref.current
    if (!el) return undefined
    const ro = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect
      setSize({ width: Math.round(width), height: Math.round(height) })
    })
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  return [ref, size]
}

export function TimelineChart({ data }) {
  const [ref, size] = useElementSize()
  // Le SVG est toujours rendu pour que la mesure de taille démarre dès le montage
  const rows = data || []
  const max = Math.max(1, ...rows.map((d) => d.COMPLETED + d.FAILED))
  // Dimensions réelles en pixels : le texte n'est jamais étiré
  const W = Math.max(size.width, 280)
  const totalH = Math.max(size.height, 200)
  const left = 34
  const bottom = 26
  const top = 8
  const H = totalH - bottom - top
  const plotW = W - left
  const bw = plotW / Math.max(1, rows.length)
  const labelEvery = Math.max(1, Math.ceil(rows.length / Math.max(2, Math.floor(plotW / 70))))
  return (
    <div className="timeline">
      <svg ref={ref} viewBox={`0 0 ${W} ${totalH}`} role="img" aria-label="Tâches terminées par minute">
        <g transform={`translate(0 ${top})`}>
        {[0, 0.25, 0.5, 0.75, 1].map((g) => (
          <g key={g}>
            <line x1={left} x2={W} y1={H - g * H} y2={H - g * H} className="grid" />
            <text x={left - 8} y={H - g * H + 4} textAnchor="end" className="axis-y">{Math.round(g * max)}</text>
          </g>
        ))}
        {rows.map((d, i) => {
          const hc = (d.COMPLETED / max) * H
          const hf = (d.FAILED / max) * H
          const x = left + i * bw + bw * 0.15
          return (
            <g key={d.minute}>
              <rect x={x} y={H - hc} width={bw * 0.7} height={hc} fill={COLORS.COMPLETED} rx="2">
                <title>{`${d.minute.slice(11)} — ${d.COMPLETED} terminée(s)`}</title>
              </rect>
              <rect x={x} y={H - hc - hf} width={bw * 0.7} height={hf} fill={COLORS.FAILED} rx="2">
                <title>{`${d.minute.slice(11)} — ${d.FAILED} échouée(s)`}</title>
              </rect>
              {i % labelEvery === 0 && (
                <text x={x + bw * 0.35} y={H + 18} textAnchor="middle" className="axis">
                  {d.minute.slice(11)}
                </text>
              )}
            </g>
          )
        })}
        </g>
      </svg>
      <div className="timeline-legend">
        <span><i style={{ background: COLORS.COMPLETED }} /> Terminées</span>
        <span><i style={{ background: COLORS.FAILED }} /> Échouées</span>
        <span className="muted">max {max}/min · heure UTC</span>
      </div>
    </div>
  )
}
