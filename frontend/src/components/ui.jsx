import { AlertTriangle, Inbox, Loader2 } from 'lucide-react'

export const STATUS_LABELS = {
  PENDING: 'En attente',
  PROCESSING: 'En cours',
  COMPLETED: 'Terminée',
  FAILED: 'Échouée',
  DELETED: 'Supprimée',
}

export const TYPE_LABELS = {
  GENERATE_REPORT: 'Génération de rapport',
  PROCESS_FILE: 'Traitement de fichier',
  SEND_NOTIFICATION: 'Envoi de notification',
  LEGACY: 'Ancienne tâche',
}

export function StatusBadge({ status }) {
  return (
    <span className={`badge badge-${(status || '').toLowerCase()}`}>
      {status === 'PROCESSING' && <Loader2 size={12} className="spin" />}
      {status}
    </span>
  )
}

export function Card({ title, actions, children, className = '' }) {
  return (
    <section className={`card ${className}`}>
      {(title || actions) && (
        <header className="card-head">
          {title && <h3>{title}</h3>}
          {actions && <div className="card-actions">{actions}</div>}
        </header>
      )}
      {children}
    </section>
  )
}

export function StatCard({ label, value, icon: Icon, tone = 'default', hint }) {
  return (
    <div className={`stat stat-${tone}`}>
      <div className="stat-icon">{Icon && <Icon size={26} />}</div>
      <div>
        <div className="stat-value">{value ?? '—'}</div>
        <div className="stat-label">{label}</div>
        {hint && <div className="stat-hint">{hint}</div>}
      </div>
    </div>
  )
}

export function PageHeader({ title, subtitle, actions }) {
  return (
    <div className="page-head">
      <div>
        <h1>{title}</h1>
        {subtitle && <p>{subtitle}</p>}
      </div>
      {actions && <div className="page-actions">{actions}</div>}
    </div>
  )
}

export function Loading({ label = 'Chargement…' }) {
  return (
    <div className="state">
      <Loader2 className="spin" size={22} /> {label}
    </div>
  )
}

export function ErrorBox({ error, onRetry }) {
  if (!error) return null
  return (
    <div className="alert alert-error">
      <AlertTriangle size={18} />
      <span>{error.message || String(error)}</span>
      {onRetry && (
        <button className="btn btn-sm" onClick={onRetry}>
          Réessayer
        </button>
      )}
    </div>
  )
}

export function Empty({ label = 'Aucune donnée' }) {
  return (
    <div className="state empty">
      <Inbox size={22} /> {label}
    </div>
  )
}

export function formatDate(iso) {
  if (!iso) return '—'
  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) return iso
  return d.toLocaleString('fr-FR', { dateStyle: 'short', timeStyle: 'medium' })
}

export function shortId(id) {
  return id && id.length > 12 ? `${id.slice(0, 8)}…` : id
}

export function ProgressBar({ value, segments }) {
  if (segments) {
    const total = segments.reduce((s, x) => s + x.value, 0) || 1
    return (
      <div className="progress">
        {segments.map((s) => (
          <div key={s.key} className={`progress-seg seg-${s.key}`} style={{ width: `${(100 * s.value) / total}%` }} title={`${s.key} : ${s.value}`} />
        ))}
      </div>
    )
  }
  return (
    <div className="progress">
      <div className="progress-seg seg-completed" style={{ width: `${value}%` }} />
    </div>
  )
}
