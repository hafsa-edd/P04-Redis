import { useState } from 'react'
import { Link } from 'react-router-dom'
import { CheckCircle2, Plus, Send, Trash2 } from 'lucide-react'
import { api } from '../services/api.js'
import { Card, ErrorBox, PageHeader, TYPE_LABELS } from '../components/ui.jsx'

const TYPE_HINTS = {
  GENERATE_REPORT: 'Paramètres utiles : format (pdf, xlsx, csv), period (ex. 2026-11)',
  PROCESS_FILE: 'Paramètres utiles : file (ex. commandes.csv)',
  SEND_NOTIFICATION: 'Paramètres utiles : channel (email, sms, push), recipient',
}

function coerce(v) {
  const s = v.trim()
  if (s === 'true') return true
  if (s === 'false') return false
  if (s !== '' && !Number.isNaN(Number(s))) return Number(s)
  return s
}

export default function CreateTask() {
  const [name, setName] = useState('')
  const [type, setType] = useState('GENERATE_REPORT')
  const [duration, setDuration] = useState('')
  const [simulateFailure, setSimulateFailure] = useState(false)
  const [params, setParams] = useState([{ key: '', value: '' }])
  const [errors, setErrors] = useState({})
  const [apiError, setApiError] = useState(null)
  const [created, setCreated] = useState(null)
  const [sending, setSending] = useState(false)

  const validate = () => {
    const e = {}
    if (!name.trim()) e.name = 'Le nom est obligatoire'
    else if (name.trim().length > 200) e.name = '200 caractères maximum'
    if (duration !== '' && (Number.isNaN(Number(duration)) || Number(duration) < 0 || Number(duration) > 30)) e.duration = 'Entre 0 et 30 secondes'
    const keys = params.map((p) => p.key.trim()).filter(Boolean)
    if (new Set(keys).size !== keys.length) e.params = 'Clés de paramètres en double'
    if (params.some((p) => !p.key.trim() && p.value.trim())) e.params = 'Chaque valeur doit avoir une clé'
    setErrors(e)
    return Object.keys(e).length === 0
  }

  const submit = async (ev) => {
    ev.preventDefault()
    setApiError(null)
    if (!validate()) return
    const body = { task: name.trim(), task_type: type, params: {} }
    params.forEach((p) => { if (p.key.trim()) body.params[p.key.trim()] = coerce(p.value) })
    if (duration !== '') body.params.duration = Number(duration)
    if (simulateFailure) body.params.simulate_failure = true
    setSending(true)
    try {
      setCreated(await api.createTask(body))
      setName('')
      setParams([{ key: '', value: '' }])
      setSimulateFailure(false)
    } catch (e) {
      setApiError(e)
    } finally {
      setSending(false)
    }
  }

  const setParam = (i, field, v) => setParams((ps) => ps.map((p, j) => (j === i ? { ...p, [field]: v } : p)))

  return (
    <>
      <PageHeader title="Nouvelle tâche" subtitle="La tâche est enregistrée (HSET) puis publiée dans le stream « tasks » (XADD)" />
      <div className="grid-2 align-start">
        <Card title="Paramètres de la tâche">
          <form className="form" onSubmit={submit} noValidate>
            <label>
              Nom de la tâche *
              <input value={name} onChange={(e) => setName(e.target.value)} placeholder="Ex. Rapport mensuel des ventes" maxLength={200} className={errors.name ? 'invalid' : ''} />
              {errors.name && <span className="field-error">{errors.name}</span>}
            </label>
            <label>
              Type de traitement *
              <select value={type} onChange={(e) => setType(e.target.value)}>
                {['GENERATE_REPORT', 'PROCESS_FILE', 'SEND_NOTIFICATION'].map((t) => (
                  <option key={t} value={t}>{TYPE_LABELS[t]} ({t})</option>
                ))}
              </select>
              <span className="muted small">{TYPE_HINTS[type]}</span>
            </label>
            <label>
              Durée simulée (secondes, facultatif)
              <input type="number" min="0" max="30" step="0.1" value={duration} onChange={(e) => setDuration(e.target.value)} placeholder="Par défaut selon le type" className={errors.duration ? 'invalid' : ''} />
              {errors.duration && <span className="field-error">{errors.duration}</span>}
            </label>

            <fieldset>
              <legend>Paramètres facultatifs</legend>
              {params.map((p, i) => (
                <div className="param-row" key={i}>
                  <input placeholder="clé" value={p.key} onChange={(e) => setParam(i, 'key', e.target.value)} />
                  <input placeholder="valeur" value={p.value} onChange={(e) => setParam(i, 'value', e.target.value)} />
                  <button type="button" className="btn btn-sm btn-ghost" onClick={() => setParams((ps) => (ps.length > 1 ? ps.filter((_, j) => j !== i) : [{ key: '', value: '' }]))} aria-label="Retirer">
                    <Trash2 size={15} />
                  </button>
                </div>
              ))}
              {errors.params && <span className="field-error">{errors.params}</span>}
              <button type="button" className="btn btn-sm btn-ghost" onClick={() => setParams((ps) => [...ps, { key: '', value: '' }])}>
                <Plus size={15} /> Ajouter un paramètre
              </button>
            </fieldset>

            <label className="checkbox">
              <input type="checkbox" checked={simulateFailure} onChange={(e) => setSimulateFailure(e.target.checked)} />
              Simuler un échec (démonstration de la gestion des erreurs)
            </label>

            <ErrorBox error={apiError} />
            <button className="btn btn-primary" disabled={sending} type="submit">
              <Send size={16} /> {sending ? 'Création…' : 'Créer la tâche'}
            </button>
          </form>
        </Card>

        {created ? (
          <Card className="success-card">
            <CheckCircle2 size={36} className="success-icon" />
            <h3>Tâche créée avec succès</h3>
            <dl className="kv">
              <dt>Identifiant</dt><dd><code>{created.task_id}</code></dd>
              <dt>Statut</dt><dd>{created.status}</dd>
              <dt>Message du stream</dt><dd><code>{created.stream_id}</code></dd>
            </dl>
            <Link className="btn btn-primary" to={`/tasks/${created.task_id}`}>Suivre la tâche</Link>
          </Card>
        ) : (
          <Card title="Cycle de vie">
            <ol className="steps">
              <li><strong>PENDING</strong> — enregistrée dans <code>task:&#123;id&#125;</code> et publiée dans le stream</li>
              <li><strong>PROCESSING</strong> — lue par un worker via <code>XREADGROUP</code></li>
              <li><strong>COMPLETED</strong> — résultat enregistré, puis <code>XACK</code></li>
              <li><strong>FAILED</strong> — après {3} tentatives infructueuses</li>
            </ol>
          </Card>
        )}
      </div>
    </>
  )
}
