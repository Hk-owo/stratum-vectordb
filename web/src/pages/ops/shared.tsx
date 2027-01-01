import { useMemo, useState } from 'react'

import { ApiError } from '../../api/client'
import { SERVICES, type ClusterNode, type ServiceId, type Tone } from '../../api/ops'
import {
  formatTimeMs,
  parseLogLines,
  type LogLevel,
  type ParsedLogEntry,
} from '../../observability/logParser'

export const LOG_LINES = 300

const LEVEL_TONE: Record<LogLevel, string> = {
  debug: '',
  info: 'accent',
  warn: 'warn',
  error: 'bad',
  unknown: '',
}

function formatFieldVal(v: unknown): string {
  if (typeof v === 'string') return v
  if (typeof v === 'number' || typeof v === 'boolean') return String(v)
  try {
    return JSON.stringify(v)
  } catch {
    return String(v)
  }
}

export function LogView({
  text = '',
  entries,
  filter = '',
  source = 'local',
  showSource = false,
}: {
  text?: string[] | string
  entries?: readonly ParsedLogEntry[]
  filter?: string
  source?: string
  showSource?: boolean
}) {
  const [mode, setMode] = useState<'structured' | 'raw'>('structured')
  const [levelFilter, setLevelFilter] = useState<'all' | 'warn_err' | LogLevel>('all')

  const rawLines = useMemo(() => (Array.isArray(text) ? text : text.split('\n')), [text])
  const parsed = useMemo(
    () => (entries !== undefined ? entries : parseLogLines(rawLines, source)),
    [entries, rawLines, source],
  )
  const hasStructured = useMemo(() => parsed.some((p) => p.isJson), [parsed])

  const q = filter.trim().toLowerCase()
  const filteredEntries = useMemo(() => {
    return parsed.filter((e) => {
      if (levelFilter === 'warn_err' && e.level !== 'warn' && e.level !== 'error') return false
      if (levelFilter !== 'all' && levelFilter !== 'warn_err' && e.level !== levelFilter) {
        return false
      }
      if (
        q !== '' &&
        !e.raw.toLowerCase().includes(q) &&
        !e.source.toLowerCase().includes(q)
      ) {
        return false
      }
      return true
    })
  }, [parsed, levelFilter, q])

  if (parsed.length === 0) {
    return <p className="muted small">（空）</p>
  }

  return (
    <div className="log-panel">
      <div className="log-panel-bar">
        <div className="toolbar-group">
          {(
            [
              ['all', `全部 (${parsed.length})`],
              ['warn_err', 'WARN+ERROR'],
              ['error', 'ERROR'],
              ['warn', 'WARN'],
              ['info', 'INFO'],
              ['debug', 'DEBUG'],
            ] as const
          ).map(([lvl, label]) => (
            <button
              key={lvl}
              type="button"
              className={`btn-sm ${levelFilter === lvl ? 'btn-primary' : ''}`}
              onClick={() => setLevelFilter(lvl)}
            >
              {label}
            </button>
          ))}
        </div>
        {hasStructured && (
          <div className="toolbar-group">
            <button
              type="button"
              className={`btn-sm ${mode === 'structured' ? 'btn-primary' : ''}`}
              onClick={() => setMode('structured')}
            >
              结构化
            </button>
            <button
              type="button"
              className={`btn-sm ${mode === 'raw' ? 'btn-primary' : ''}`}
              onClick={() => setMode('raw')}
            >
              原文
            </button>
          </div>
        )}
      </div>

      {filteredEntries.length === 0 ? (
        <p className="muted small" style={{ marginTop: 8 }}>
          {q === '' ? '当前级别下没有日志行' : `没有包含 "${filter.trim()}" 的日志行`}
        </p>
      ) : mode === 'raw' || !hasStructured ? (
        <pre className="log-view">
          {filteredEntries.map((e) => (showSource ? `[${e.source}] ${e.raw}` : e.raw)).join('\n')}
        </pre>
      ) : (
        <div className="log-structured">
          {filteredEntries.map((entry) => (
            <StructuredLogRow key={entry.id} entry={entry} showSource={showSource} />
          ))}
        </div>
      )}
    </div>
  )
}

function StructuredLogRow({
  entry,
  showSource,
}: {
  entry: ParsedLogEntry
  showSource: boolean
}) {
  const fieldEntries = Object.entries(entry.fields)
  return (
    <div className={`log-row log-row-${entry.level}`}>
      <span className="log-ts mono">{formatTimeMs(entry.tsMs)}</span>
      {showSource && <span className="chip log-lvl">{entry.source}</span>}
      <span className={`chip log-lvl ${LEVEL_TONE[entry.level]}`}>{entry.level.toUpperCase()}</span>
      <span className="log-msg">{entry.msg}</span>
      {fieldEntries.length > 0 && (
        <span className="log-fields">
          {fieldEntries.slice(0, 8).map(([k, v]) => (
            <span key={k} className="log-kv mono">
              <span className="muted">{k}=</span>
              {formatFieldVal(v)}
            </span>
          ))}
          {fieldEntries.length > 8 && (
            <span className="muted small">+{fieldEntries.length - 8}</span>
          )}
        </span>
      )}
    </div>
  )
}

export function Badge({ badge }: { badge: { label: string; tone: Tone } }) {
  return <span className={badge.tone === '' ? 'chip' : `chip ${badge.tone}`}>{badge.label}</span>
}

export function TextField({
  label,
  value,
  onChange,
  hint,
}: {
  label: string
  value: string
  onChange: (v: string) => void
  hint?: string
}) {
  return (
    <label>
      <span>{label}</span>
      <input value={value} onChange={(e) => onChange(e.target.value)} />
      {hint !== undefined && <span className="muted small">{hint}</span>}
    </label>
  )
}

export function NumField({
  label,
  value,
  onChange,
  hint,
}: {
  label: string
  value: number | undefined
  onChange: (v: number) => void
  hint?: string
}) {
  return (
    <label>
      <span>{label}</span>
      <input
        type="number"
        value={value === undefined || value === 0 ? '' : String(value)}
        onChange={(e) => onChange(num(e.target.value))}
      />
      {hint !== undefined && <span className="muted small">{hint}</span>}
    </label>
  )
}

export function num(v: string): number {
  const n = Number(v)
  return Number.isFinite(n) ? n : 0
}

export function reason(err: unknown): string {
  if (err instanceof ApiError) return err.message
  return err instanceof Error ? err.message : String(err)
}

export function reachabilityBadge(n: ClusterNode): { label: string; tone: Tone } {
  if (n.local === true) return { label: '本机', tone: 'ok' }
  if (n.online === true) return { label: '在线', tone: 'ok' }
  return { label: '离线', tone: 'bad' }
}

export function missingServices(reported: ServiceId[]): ServiceId[] {
  return SERVICES.filter((id) => !reported.includes(id))
}
