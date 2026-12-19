import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { CheckCircle2, Clock, Loader2, PlayCircle, RotateCcw, XCircle } from 'lucide-react'
import { usePolling } from '../hooks/usePolling.js'
import { api } from '../services/api.js'
import { Card, Empty, ErrorBox, Loading, PageHeader, ProgressBar, StatCard, TYPE_LABELS, formatDate, shortId } from '../components/ui.jsx'

export default function Simulation() {
  const [count, setCount] = useState(100)
  const [failureRate, setFailureRate] = useState(5)
  const [transientRate, setTransientRate] = useState(5)
  const [maxDuration, setMaxDuration] = useState(1)
  const [simId, setSimId] = useState(null)
  const [starting, setStarting] = useState(false)
  const [startError, setStartError] = useState(null)

  const history = usePolling(() => api.listSimulations(), 0)
  // Reprendre la dernière simulation à l'ouverture de la page
  useEffect(() => {
    if (!simId && history.data?.length) setSimId(history.data[0].simulation_id)
  }, [history.data, simId])

  const sim = usePolling(() => (simId ? api.getSimulation(simId) : Promise.resolve(null)), 1500, [simId])
  const s = sim.data

  const start = async () => {
    setStarting(true)
    setStartError(null)
    try {
      const res = await api.startSimulation({
        count: Number(count),
        failure_rate: Number(failureRate) / 100,
        transient_failure_rate: Number(transientRate) / 100,
        max_duration: Number(maxDuration),
      })
      setSimId(res.simulation_id)
      history.refresh()
    } catch (e) {
      setStartError(e)
    } finally {
      setStarting(false)
    }
  }

  return (
    <>
      <PageHeader title="Simulation de charge" subtitle="Génère des tâches fictives réparties entre les 3 types et suit leur traitement par les workers" />

      <Card title="Paramètres">
        <div className="sim-form">
          <label>Nombre de tâches<input type="number" min="1" max="500" value={count} onChange={(e) => setCount(e.target.value)} /></label>
          <label>Échecs définitifs (%)<input type="number" min="0" max="100" value={failureRate} onChange={(e) => setFailureRate(e.target.value)} /></label>
          <label>Échecs aléatoires (%)<input type="number" min="0" max="100" value={transientRate} onChange={(e) => setTransientRate(e.target.value)} /></label>
          <label>Durée max (s)<input type="number" min="0" max="10" step="0.1" value={maxDuration} onChange={(e) => setMaxDuration(e.target.value)} /></label>
          <button className="btn btn-primary" onClick={start} disabled={starting}>
            {starting ? <Loader2 size={16} className="spin" /> : <PlayCircle size={16} />} Lancer la simulation
          </button>
        </div>
        <p className="muted small">
          Les « échecs définitifs » échouent à chaque tentative (FAILED après 3 essais) ; les « échecs aléatoires » ont 50 % de chances d'échouer
          à chaque tentative et sont souvent récupérés. Au moins un worker doit être démarré.
        </p>
        <ErrorBox error={startError} />
      </Card>

      {!simId ? (
        history.loading ? <Loading /> : <Card><Empty label="Aucune simulation lancée pour le moment" /></Card>
      ) : sim.error ? <ErrorBox error={sim.error} onRetry={sim.refresh} /> : !s ? <Loading /> : (
        <>
          <Card title={`Simulation ${s.simulation_id} — ${formatDate(s.created_at)}`}
            actions={s.done ? <span className="badge badge-completed">Terminée</span> : <span className="badge badge-processing"><Loader2 size={12} className="spin" /> En cours</span>}>
            <div className="progress-head">
              <strong>{s.progress} %</strong>
              <span className="muted">{s.finished} / {s.total} tâches traitées</span>
            </div>
            <ProgressBar segments={[
              { key: 'completed', value: s.counts.COMPLETED },
              { key: 'failed', value: s.counts.FAILED },
              { key: 'processing', value: s.counts.PROCESSING },
              { key: 'pending', value: s.counts.PENDING },
            ]} />
            <div className="grid-stats mt">
              <StatCard label="En attente" value={s.counts.PENDING} icon={Clock} tone="pending" />
              <StatCard label="En cours" value={s.counts.PROCESSING} icon={Loader2} tone="processing" />
              <StatCard label="Terminées" value={s.counts.COMPLETED} icon={CheckCircle2} tone="completed" />
              <StatCard label="Échouées" value={s.counts.FAILED} icon={XCircle} tone="failed" />
              <StatCard label="Avec ré-essai" value={s.retried_tasks} icon={RotateCcw} tone="primary" />
            </div>
          </Card>

          <div className="grid-2 align-start">
            <Card title="Résumé">
              <dl className="kv">
                <dt>Tâches générées</dt><dd>{s.total}</dd>
                <dt>Échecs programmés</dt><dd>{s.planned_failures}</dd>
                <dt>Taux de réussite</dt><dd>{s.success_rate != null ? `${s.success_rate} %` : '—'}</dd>
                <dt>Fin du traitement</dt><dd>{s.done ? formatDate(s.finished_at) : 'en cours…'}</dd>
              </dl>
              <div className="table-wrap mt"><table className="table compact">
                <thead><tr><th>Type</th><th>Total</th><th>OK</th><th>Échecs</th></tr></thead>
                <tbody>
                  {Object.entries(s.by_type).map(([k, v]) => (
                    <tr key={k}><td>{TYPE_LABELS[k] || k}</td><td>{v.total}</td><td>{v.COMPLETED}</td><td>{v.FAILED}</td></tr>
                  ))}
                </tbody>
              </table></div>
            </Card>
            <Card title={`Tâches échouées (${s.failed_tasks.length})`}>
              {s.failed_tasks.length ? (
                <ul className="failed-list">
                  {s.failed_tasks.map((f) => (
                    <li key={f.task_id}>
                      <Link to={`/tasks/${f.task_id}`}><strong>{f.task}</strong></Link> <code>{shortId(f.task_id)}</code>
                      <small className="muted">{f.attempts} tentative(s) — {f.error}</small>
                    </li>
                  ))}
                </ul>
              ) : <Empty label="Aucun échec" />}
            </Card>
          </div>
        </>
      )}

      {history.data?.length > 1 && (
        <Card title="Simulations précédentes">
          <div className="chips">
            {history.data.map((h) => (
              <button key={h.simulation_id} className={`chip ${h.simulation_id === simId ? 'active' : ''}`} onClick={() => setSimId(h.simulation_id)}>
                {h.simulation_id} · {h.count} tâches · {formatDate(h.created_at)}
              </button>
            ))}
          </div>
        </Card>
      )}
    </>
  )
}
