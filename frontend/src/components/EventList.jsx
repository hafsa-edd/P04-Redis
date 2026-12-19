import { Link } from 'react-router-dom'
import { StatusBadge, formatDate, shortId } from './ui.jsx'

export default function EventList({ events, showTask = false }) {
  return (
    <ol className="events">
      {events.map((e) => (
        <li key={`${e.event_id}-${e.task_id}`} className={`event ev-${(e.status || '').toLowerCase()}`}>
          <span className="event-dot" />
          <div className="event-body">
            <div className="event-top">
              <StatusBadge status={e.status} />
              <time>{formatDate(e.timestamp)}</time>
            </div>
            <p>{e.message}</p>
            <small className="muted">
              {showTask && e.task_id && (
                <>
                  Tâche <Link to={`/tasks/${e.task_id}`}>{shortId(e.task_id)}</Link>
                </>
              )}
              {e.worker_id && <> · {e.worker_id}</>}
            </small>
          </div>
        </li>
      ))}
    </ol>
  )
}
