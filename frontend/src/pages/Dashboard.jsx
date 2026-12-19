import { useCallback, useRef, useState } from 'react'
import { Link } from 'react-router-dom'
import { CheckCircle2, Clock, Database, ListTodo, Loader2, Percent, RefreshCw, Server, XCircle } from 'lucide-react'
import { usePolling } from '../hooks/usePolling.js'
import { api } from '../services/api.js'
import { Card, Empty, ErrorBox, Loading, PageHeader, StatCard } from '../components/ui.jsx'
import { DonutChart, TimelineChart } from '../components/Charts.jsx'
import EventList from '../components/EventList.jsx'

export default function Dashboard() {
  const stats = usePolling(() => api.stats(), 3000)
  const health = usePolling(() => api.health(), 5000)
  const events = usePolling(() => api.recentEvents(12), 3000)
  const timeline = usePolling(() => api.timeline(30), 10000)
  const s = stats.data

  // Actualisation manuelle : les 4 requêtes partent en parallèle ; le bouton est
  // désactivé tant qu'elles ne sont pas toutes revenues (pas de clics en rafale).
  const [manual, setManual] = useState({ running: false, error: null, at: null })
  const runningRef = useRef(false)
  const sources = [
    ['statistiques', stats],
    ['état du système', health],
    ['activité récente', events],
    ['graphique', timeline],
  ]
  const refreshAll = useCallback(async () => {
    if (runningRef.current) return
    runningRef.current = true
    setManual((m) => ({ ...m, running: true, error: null }))
    const results = await Promise.all(sources.map(([, src]) => src.refresh()))
    // /health répond 503 quand Redis est hors service : ce n'est pas un échec de l'actualisation
    const failed = sources.filter(([, src], i) => !results[i].ok && !(src === health && results[i].error?.status === 503))
    runningRef.current = false
    setManual({
      running: false,
      at: new Date(),
      error: failed.length
        ? new Error(`Actualisation incomplète (${failed.map(([name]) => name).join(', ')}) : ${results[sources.indexOf(failed[0])].error.message}`)
        : null,
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [stats.refresh, health.refresh, events.refresh, timeline.refresh])

  // API joignable = /health a répondu (même 503) ; Redis « up » seulement si la dernière réponse le dit
  const apiUp = !(health.error && health.error.status === 0)
  const redisUp = !health.error && health.data?.redis?.status === 'up'

  return (
    <>
      <PageHeader
        title="Tableau de bord"
        subtitle="Vue d'ensemble des traitements asynchrones (données en direct depuis Redis)"
        actions={
          <>
            {manual.at && <span className="muted small" aria-live="polite">Actualisé à {manual.at.toLocaleTimeString('fr-FR')}</span>}
            <button className="btn" onClick={refreshAll} disabled={manual.running} aria-busy={manual.running}>
              <RefreshCw size={16} className={manual.running ? 'spin' : undefined} /> {manual.running ? 'Actualisation…' : 'Actualiser'}
            </button>
          </>
        }
      />
      <ErrorBox error={manual.error} onRetry={refreshAll} />
      {!manual.error && <ErrorBox error={stats.error} onRetry={stats.refresh} />}

      <div className="grid-stats">
        <StatCard label="Total des tâches" value={s?.total} icon={ListTodo} />
        <StatCard label="En attente" value={s?.PENDING} icon={Clock} tone="pending" />
        <StatCard label="En cours" value={s?.PROCESSING} icon={Loader2} tone="processing" />
        <StatCard label="Terminées" value={s?.COMPLETED} icon={CheckCircle2} tone="completed" />
        <StatCard label="Échouées" value={s?.FAILED} icon={XCircle} tone="failed" />
        <StatCard label="Taux de réussite" value={s?.success_rate != null ? `${s.success_rate} %` : '—'} icon={Percent} tone="primary"
          hint="terminées / (terminées + échouées)" />
      </div>

      <div className="grid-dash">
        <Card title="Répartition des statuts">
          {stats.loading && !s ? <Loading /> : <DonutChart stats={s} />}
        </Card>
        <Card title="Évolution des traitements (30 dernières minutes)">
          {timeline.error ? <ErrorBox error={timeline.error} /> : timeline.loading && !timeline.data ? <Loading /> : <TimelineChart data={timeline.data} />}
        </Card>
      </div>

      <div className="grid-dash align-start">
        <Card title="État du système">
          <div className="health-list">
            <div className={`health-item ${apiUp ? 'ok' : 'ko'}`}>
              <Server size={22} /> API FastAPI
              <strong>{apiUp ? 'En ligne' : 'Hors ligne'}</strong>
            </div>
            <div className={`health-item ${redisUp ? 'ok' : 'ko'}`}>
              <Database size={22} /> Redis {redisUp ? health.data?.redis?.version || '' : ''}
              <strong>{redisUp ? 'Connecté' : 'Indisponible'}</strong>
            </div>
          </div>
          <p className="muted small">
            Vérification toutes les 5 s via <code>GET /health</code>.{' '}
            <Link to="/monitoring">Voir le monitoring détaillé →</Link>
          </p>
        </Card>
        <Card title="Activité récente" actions={<Link to="/tasks" className="btn btn-sm btn-ghost">Toutes les tâches</Link>}>
          {events.error ? <ErrorBox error={events.error} /> : events.loading && !events.data ? <Loading /> :
            events.data?.length ? <EventList events={events.data} showTask /> : <Empty label="Aucune activité pour le moment" />}
        </Card>
      </div>
    </>
  )
}
