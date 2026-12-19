import { Fragment } from 'react'
import { CheckCircle2, Clock, Cpu, Database, Loader2, RefreshCw, XCircle } from 'lucide-react'
import { usePolling } from '../hooks/usePolling.js'
import { api } from '../services/api.js'
import { Card, Empty, ErrorBox, Loading, PageHeader, StatCard, formatDate, shortId } from '../components/ui.jsx'

function ms(v) {
  if (v == null) return '—'
  if (v < 1000) return `${v} ms`
  if (v < 60000) return `${(v / 1000).toFixed(1)} s`
  return `${Math.round(v / 60000)} min`
}

export default function Monitoring() {
  const mon = usePolling(() => api.monitoring(), 3000)
  const m = mon.data

  return (
    <>
      <PageHeader
        title="Monitoring"
        subtitle="Stream, groupe de consommateurs, messages en attente d'ACK et workers (rafraîchi toutes les 3 s)"
        actions={<button className="btn" onClick={mon.refresh}><RefreshCw size={16} /> Actualiser</button>}
      />
      <ErrorBox error={mon.error} onRetry={mon.refresh} />
      {mon.loading && !m ? <Loading /> : !m ? null : (
        <>
          <div className="grid-stats">
            <StatCard label="En attente" value={m.stats.PENDING} icon={Clock} tone="pending" />
            <StatCard label="En traitement" value={m.stats.PROCESSING} icon={Loader2} tone="processing" />
            <StatCard label="Terminées" value={m.stats.COMPLETED} icon={CheckCircle2} tone="completed" />
            <StatCard label="Échouées" value={m.stats.FAILED} icon={XCircle} tone="failed" />
            <StatCard label="Messages non acquittés" value={m.pending.pending} icon={Database} tone="primary" hint="XPENDING tasks task_group" />
          </div>

          <div className="grid-2 align-start">
            <Card title="Stream & Consumer Group">
              <dl className="kv">
                <dt>Stream</dt><dd><code>{m.stream.name}</code> — {m.stream.length ?? 0} message(s)</dd>
                <dt>Premier / dernier ID</dt><dd><code>{m.stream.first_entry_id || '—'}</code> / <code>{m.stream.last_entry_id || '—'}</code></dd>
                {m.groups.map((g) => (
                  <Fragment key={g.name}>
                    <dt>Groupe</dt><dd><code>{g.name}</code> · {g.consumers} consommateur(s)</dd>
                    <dt>Dernier livré</dt><dd><code>{g.last_delivered_id}</code></dd>
                    <dt>En attente / retard (lag)</dt><dd>{g.pending} / {g.lag ?? '—'}</dd>
                  </Fragment>
                ))}
              </dl>
            </Card>
            <Card title="Système">
              <dl className="kv">
                <dt>Redis</dt><dd>{m.redis.version}</dd>
                <dt>Uptime</dt><dd>{Math.round((m.redis.uptime_s || 0) / 60)} min</dd>
                <dt>Clients connectés</dt><dd>{m.redis.connected_clients}</dd>
                <dt>Mémoire utilisée</dt><dd>{m.redis.used_memory_human}</dd>
                <dt>Commandes traitées</dt><dd>{m.redis.total_commands_processed?.toLocaleString('fr-FR')}</dd>
                <dt>Tentatives max</dt><dd>{m.config.max_attempts}</dd>
                <dt>Récupération (XCLAIM)</dt><dd>après {ms(m.config.claim_idle_ms)} d'inactivité, vérif. toutes les {m.config.recovery_interval_s} s</dd>
              </dl>
            </Card>
          </div>

          <Card title="Activité des workers">
            {m.workers.length ? (
              <div className="table-wrap">
                <table className="table">
                  <thead><tr><th>Worker</th><th>État</th><th>Tâche en cours</th><th>Terminées</th><th>Échouées</th><th>Récupérées</th><th>Dernier signal</th></tr></thead>
                  <tbody>
                    {m.workers.map((w) => (
                      <tr key={w.name} className={w.online ? '' : 'row-muted'}>
                        <td className="strong"><Cpu size={14} /> {w.name}</td>
                        <td><span className={`badge ${w.online ? (w.state === 'busy' ? 'badge-processing' : 'badge-completed') : 'badge-offline'}`}>
                          {w.online ? (w.state === 'busy' ? 'occupé' : 'disponible') : 'hors ligne'}
                        </span></td>
                        <td><code>{w.current_task ? shortId(w.current_task) : '—'}</code></td>
                        <td>{w.processed ?? '—'}</td>
                        <td>{w.failed ?? '—'}</td>
                        <td>{w.recovered ?? '—'}</td>
                        <td className="muted">{w.online ? formatDate(w.last_seen) : 'heartbeat expiré'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : <Empty label="Aucun worker n'a encore été démarré" />}
          </Card>

          <div className="grid-2 align-start">
            <Card title="Consommateurs du groupe (XINFO CONSUMERS)">
              {m.consumers.length ? (
                <div className="table-wrap"><table className="table compact">
                  <thead><tr><th>Consommateur</th><th>Messages en attente</th><th>Inactif depuis</th></tr></thead>
                  <tbody>
                    {m.consumers.map((c) => (
                      <tr key={c.name}><td>{c.name}</td><td>{c.pending}</td><td>{ms(c.idle_ms)}</td></tr>
                    ))}
                  </tbody>
                </table></div>
              ) : <Empty />}
            </Card>
            <Card title="Messages en attente d'ACK (XPENDING)">
              {m.pending_messages.length ? (
                <div className="table-wrap"><table className="table compact">
                  <thead><tr><th>Message</th><th>Consommateur</th><th>Inactif</th><th>Livraisons</th></tr></thead>
                  <tbody>
                    {m.pending_messages.map((p) => (
                      <tr key={p.message_id} className={p.idle_ms > m.config.claim_idle_ms ? 'row-warn' : ''}>
                        <td><code>{p.message_id}</code></td><td>{p.consumer}</td><td>{ms(p.idle_ms)}</td><td>{p.delivery_count}</td>
                      </tr>
                    ))}
                  </tbody>
                </table></div>
              ) : <Empty label="Aucun message en attente : tout est acquitté" />}
              <p className="muted small">Une ligne surlignée dépasse le délai d'inactivité : elle sera récupérée par XCLAIM.</p>
            </Card>
          </div>
        </>
      )}
    </>
  )
}
