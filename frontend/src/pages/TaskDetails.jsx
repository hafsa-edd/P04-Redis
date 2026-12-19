import { useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'
import { ArrowLeft, RefreshCw, RotateCcw, Trash2 } from 'lucide-react'
import { usePolling } from '../hooks/usePolling.js'
import { api } from '../services/api.js'
import { Card, Empty, ErrorBox, Loading, PageHeader, StatusBadge, TYPE_LABELS, formatDate } from '../components/ui.jsx'
import EventList from '../components/EventList.jsx'

export default function TaskDetails() {
  const { id } = useParams()
  const navigate = useNavigate()
  const [actionError, setActionError] = useState(null)
  const [busy, setBusy] = useState(false)
  const task = usePolling(() => api.getTask(id), 2000, [id])
  const events = usePolling(() => api.getEvents(id), 2000, [id])
  const t = task.data

  const run = async (fn, after) => {
    setBusy(true)
    setActionError(null)
    try {
      await fn()
      after?.()
      task.refresh()
      events.refresh()
    } catch (e) {
      setActionError(e)
    } finally {
      setBusy(false)
    }
  }

  if (task.loading && !t) return <Loading />
  if (task.error && !t) {
    return (
      <>
        <PageHeader title="Détails de la tâche" actions={<Link className="btn" to="/tasks"><ArrowLeft size={16} /> Retour</Link>} />
        <ErrorBox error={task.error} onRetry={task.refresh} />
      </>
    )
  }

  return (
    <>
      <PageHeader
        title={t.task}
        subtitle={<><StatusBadge status={t.status} /> <code className="ml">{t.task_id}</code></>}
        actions={
          <>
            <Link className="btn" to="/tasks"><ArrowLeft size={16} /> Retour</Link>
            <button className="btn" onClick={() => { task.refresh(); events.refresh() }}><RefreshCw size={16} /> Actualiser</button>
            {t.status === 'FAILED' && (
              <button className="btn btn-primary" disabled={busy} onClick={() => run(() => api.retryTask(t.task_id))}>
                <RotateCcw size={16} /> Relancer
              </button>
            )}
            <button className="btn danger" disabled={busy || t.status === 'PROCESSING'}
              onClick={() => window.confirm('Supprimer cette tâche ?') && run(() => api.deleteTask(t.task_id), () => navigate('/tasks'))}>
              <Trash2 size={16} /> Supprimer
            </button>
          </>
        }
      />
      <ErrorBox error={actionError} />

      <div className="grid-2 align-start">
        <Card title="Informations">
          <dl className="kv">
            <dt>Identifiant</dt><dd><code>{t.task_id}</code></dd>
            <dt>Nom</dt><dd>{t.task}</dd>
            <dt>Type</dt><dd>{TYPE_LABELS[t.task_type] || t.task_type} <span className="muted">({t.task_type})</span></dd>
            <dt>Statut</dt><dd><StatusBadge status={t.status} /></dd>
            <dt>Créée le</dt><dd>{formatDate(t.created_at)}</dd>
            <dt>Démarrée le</dt><dd>{formatDate(t.started_at)}</dd>
            <dt>Terminée le</dt><dd>{formatDate(t.completed_at)}</dd>
            <dt>Worker</dt><dd>{t.worker_id || '—'}</dd>
            <dt>Tentatives</dt><dd>{t.attempts}</dd>
            <dt>Relances manuelles</dt><dd>{t.manual_retries}</dd>
            <dt>Message du stream</dt><dd><code>{t.stream_id || '—'}</code></dd>
            {t.simulation_id && (<><dt>Simulation</dt><dd><code>{t.simulation_id}</code></dd></>)}
          </dl>
        </Card>
        <div className="stack">
          {t.error && (
            <Card title="Message d'erreur" className="error-card">
              <pre className="code">{t.error}</pre>
            </Card>
          )}
          <Card title="Résultat">
            {t.result ? <pre className="code">{JSON.stringify(t.result, null, 2)}</pre> : <Empty label="Pas encore de résultat" />}
          </Card>
          <Card title="Paramètres">
            {Object.keys(t.params || {}).length ? <pre className="code">{JSON.stringify(t.params, null, 2)}</pre> : <Empty label="Aucun paramètre" />}
          </Card>
        </div>
      </div>

      <Card title="Historique des changements de statut">
        {events.error ? <ErrorBox error={events.error} /> : events.data?.length ? <EventList events={events.data} /> : <Empty />}
      </Card>
    </>
  )
}
