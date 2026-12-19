import { useEffect, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { Eye, Plus, RefreshCw, RotateCcw, Search, Trash2 } from 'lucide-react'
import { usePolling } from '../hooks/usePolling.js'
import { api } from '../services/api.js'
import { Card, Empty, ErrorBox, Loading, PageHeader, STATUS_LABELS, StatusBadge, TYPE_LABELS, formatDate, shortId } from '../components/ui.jsx'
import Pagination from '../components/Pagination.jsx'

export default function Tasks() {
  const [status, setStatus] = useState('')
  const [search, setSearch] = useState('')
  const [query, setQuery] = useState('')
  const [page, setPage] = useState(1)
  const [actionError, setActionError] = useState(null)
  const [busy, setBusy] = useState(null)
  const navigate = useNavigate()

  // Recherche différée (300 ms) pour ne pas appeler l'API à chaque frappe
  useEffect(() => {
    const t = setTimeout(() => { setQuery(search.trim()); setPage(1) }, 300)
    return () => clearTimeout(t)
  }, [search])

  const list = usePolling(
    () => api.listTasks({ status, search: query, page, page_size: 15 }),
    5000,
    [status, query, page],
  )

  const act = async (fn, id) => {
    setBusy(id)
    setActionError(null)
    try {
      await fn()
      await list.refresh()
    } catch (e) {
      setActionError(e)
    } finally {
      setBusy(null)
    }
  }

  const onDelete = (t) => {
    if (window.confirm(`Supprimer la tâche « ${t.task} » ?`)) act(() => api.deleteTask(t.task_id), t.task_id)
  }

  const d = list.data
  return (
    <>
      <PageHeader
        title="Gestion des tâches"
        subtitle="Liste des tâches enregistrées dans Redis (index ZSET, plus récentes d'abord)"
        actions={
          <>
            <button className="btn" onClick={list.refresh}><RefreshCw size={16} /> Actualiser</button>
            <Link className="btn btn-primary" to="/tasks/new"><Plus size={16} /> Nouvelle tâche</Link>
          </>
        }
      />
      <Card>
        <div className="toolbar">
          <label className="input-icon">
            <Search size={16} />
            <input type="search" placeholder="Rechercher par nom ou identifiant…" value={search} onChange={(e) => setSearch(e.target.value)} />
          </label>
          <select value={status} onChange={(e) => { setStatus(e.target.value); setPage(1) }} aria-label="Filtrer par statut">
            <option value="">Tous les statuts</option>
            {['PENDING', 'PROCESSING', 'COMPLETED', 'FAILED'].map((s) => (
              <option key={s} value={s}>{s} — {STATUS_LABELS[s]}</option>
            ))}
          </select>
        </div>

        <ErrorBox error={list.error} onRetry={list.refresh} />
        <ErrorBox error={actionError} />

        {list.loading && !d ? <Loading /> : !d?.items.length ? <Empty label="Aucune tâche ne correspond aux critères" /> : (
          <>
            <div className="table-wrap">
              <table className="table">
                <thead>
                  <tr>
                    <th>ID</th><th>Nom de la tâche</th><th>Type</th><th>Création</th><th>Statut</th><th>Worker</th><th className="right">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {d.items.map((t) => (
                    <tr key={t.task_id} onDoubleClick={() => navigate(`/tasks/${t.task_id}`)}>
                      <td><code title={t.task_id}>{shortId(t.task_id)}</code></td>
                      <td className="strong">{t.task}</td>
                      <td>{TYPE_LABELS[t.task_type] || t.task_type}</td>
                      <td className="nowrap">{formatDate(t.created_at)}</td>
                      <td><StatusBadge status={t.status} /></td>
                      <td className="muted">{t.worker_id || '—'}</td>
                      <td className="right nowrap">
                        <Link className="btn btn-sm btn-ghost" to={`/tasks/${t.task_id}`} title="Voir détails"><Eye size={15} /> Détails</Link>
                        {t.status === 'FAILED' && (
                          <button className="btn btn-sm btn-ghost" disabled={busy === t.task_id} onClick={() => act(() => api.retryTask(t.task_id), t.task_id)} title="Relancer">
                            <RotateCcw size={15} />
                          </button>
                        )}
                        <button className="btn btn-sm btn-ghost danger" disabled={busy === t.task_id || t.status === 'PROCESSING'}
                          onClick={() => onDelete(t)} title={t.status === 'PROCESSING' ? 'Impossible : en cours de traitement' : 'Supprimer'}>
                          <Trash2 size={15} />
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <Pagination page={d.page} pages={d.pages} total={d.total} onChange={setPage} />
          </>
        )}
      </Card>
    </>
  )
}
