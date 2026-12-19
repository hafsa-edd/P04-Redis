import { NavLink, Outlet } from 'react-router-dom'
import { Activity, LayoutDashboard, ListTodo, PlayCircle, PlusCircle, Layers } from 'lucide-react'
import { usePolling } from '../hooks/usePolling.js'
import { api } from '../services/api.js'

const NAV = [
  { to: '/', label: 'Tableau de bord', icon: LayoutDashboard, end: true },
  { to: '/tasks', label: 'Gestion des tâches', icon: ListTodo, end: true },
  { to: '/tasks/new', label: 'Nouvelle tâche', icon: PlusCircle },
  { to: '/simulation', label: 'Simulation', icon: PlayCircle },
  { to: '/monitoring', label: 'Monitoring', icon: Activity },
]

function ConnectionPill() {
  const { data, error } = usePolling(() => api.health(), 10000)
  const ok = data?.redis?.status === 'up' && !error
  return (
    <div className={`conn ${ok ? 'conn-ok' : 'conn-ko'}`} title={error?.message || ''}>
      <span className="dot" />
      {error?.status === 0 ? 'API hors ligne' : ok ? `API + Redis ${data.redis.version}` : 'Redis indisponible'}
    </div>
  )
}

export default function Layout() {
  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <Layers size={28} />
          <div>
            <strong>TaskFlow</strong>
            <small>P04 · Redis Streams</small>
          </div>
        </div>
        <nav>
          {NAV.map(({ to, label, icon: Icon, end }) => (
            <NavLink key={to} to={to} end={end} className={({ isActive }) => `nav-link ${isActive ? 'active' : ''}`}>
              <Icon size={20} />
              <span>{label}</span>
            </NavLink>
          ))}
        </nav>
        <ConnectionPill />
      </aside>
      <main className="content">
        <Outlet />
      </main>
    </div>
  )
}
