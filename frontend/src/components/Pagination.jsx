import { ChevronLeft, ChevronRight } from 'lucide-react'

export default function Pagination({ page, pages, total, onChange }) {
  return (
    <div className="pagination">
      <span className="muted">{total} tâche(s)</span>
      <div>
        <button className="btn btn-sm btn-ghost" disabled={page <= 1} onClick={() => onChange(page - 1)} aria-label="Page précédente">
          <ChevronLeft size={16} />
        </button>
        <span>Page {page} / {pages}</span>
        <button className="btn btn-sm btn-ghost" disabled={page >= pages} onClick={() => onChange(page + 1)} aria-label="Page suivante">
          <ChevronRight size={16} />
        </button>
      </div>
    </div>
  )
}
