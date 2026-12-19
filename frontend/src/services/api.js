// Client HTTP de l'API FastAPI : toutes les données de l'interface viennent d'ici.
export const API_URL = (import.meta.env.VITE_API_URL || 'http://localhost:8000').replace(/\/$/, '')

export class ApiError extends Error {
  constructor(message, status) {
    super(message)
    this.status = status
  }
}

async function request(path, { method = 'GET', body, params } = {}) {
  const url = new URL(API_URL + path)
  Object.entries(params || {}).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') url.searchParams.set(k, v)
  })
  let res
  try {
    res = await fetch(url, {
      method,
      cache: 'no-store', // données en direct : jamais de réponse servie depuis un cache HTTP
      headers: body ? { 'Content-Type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    })
  } catch {
    throw new ApiError(`API injoignable (${API_URL}). Le backend est-il démarré ?`, 0)
  }
  const data = await res.json().catch(() => null)
  if (!res.ok) {
    let msg = data?.detail ?? res.statusText
    if (Array.isArray(msg)) msg = msg.map((d) => `${d.loc?.slice(1).join('.')} : ${d.msg}`).join(' ; ')
    if (typeof msg === 'object') msg = data?.redis?.error || JSON.stringify(msg)
    throw new ApiError(msg || `Erreur HTTP ${res.status}`, res.status)
  }
  return data
}

export const api = {
  root: () => request('/'),
  health: () => request('/health'),
  stats: () => request('/tasks/stats'),
  listTasks: (params) => request('/tasks', { params }),
  getTask: (id) => request(`/tasks/${encodeURIComponent(id)}`),
  getEvents: (id) => request(`/tasks/${encodeURIComponent(id)}/events`),
  createTask: (body) => request('/tasks', { method: 'POST', body }),
  createBulk: (tasks) => request('/tasks/bulk', { method: 'POST', body: { tasks } }),
  retryTask: (id) => request(`/tasks/${encodeURIComponent(id)}/retry`, { method: 'POST' }),
  deleteTask: (id) => request(`/tasks/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  recentEvents: (limit = 15) => request('/events/recent', { params: { limit } }),
  timeline: (minutes = 30) => request('/stats/timeline', { params: { minutes } }),
  monitoring: () => request('/monitoring'),
  startSimulation: (body) => request('/simulations', { method: 'POST', body }),
  getSimulation: (id) => request(`/simulations/${encodeURIComponent(id)}`),
  listSimulations: () => request('/simulations'),
}
