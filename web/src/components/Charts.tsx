/**
 * 零依赖轻量 SVG 可视化组件，供日志洞察（第一层）与实时指标（第二层）共用。
 */
import type { LevelBucket } from '../observability/logParser'

// ---------------------------------------------------------------- 日志级别时间分桶柱状图

export interface BucketRange {
  startMs: number
  endMs: number
}

export function LevelTimelineChart({
  buckets,
  selectedBucket,
  onSelectBucket,
}: {
  buckets: readonly LevelBucket[]
  selectedBucket: BucketRange | null
  onSelectBucket?: (bucket: BucketRange | null) => void
}) {
  if (buckets.length === 0) {
    return (
      <div className="chart-wrap">
        <p className="muted small">暂无带时间戳的日志，无法绘制时间分布。</p>
        {selectedBucket !== null && onSelectBucket !== undefined && (
          <div>
            <button type="button" className="btn-sm" onClick={() => onSelectBucket(null)}>
              清除时间桶筛选
            </button>
          </div>
        )}
      </div>
    )
  }

  const maxTotal = buckets.reduce((m, b) => (b.total > m ? b.total : m), 1)
  const width = 640
  const height = 140
  const padLeft = 34
  const padRight = 10
  const padTop = 10
  const padBottom = 24
  const plotW = width - padLeft - padRight
  const plotH = height - padTop - padBottom
  const slotW = plotW / buckets.length
  const barW = Math.max(4, Math.min(26, slotW * 0.72))

  // X 轴最多显示 6 个刻度标签，避免重叠
  const labelEvery = Math.max(1, Math.ceil(buckets.length / 6))

  return (
    <div className="chart-wrap">
      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="chart-svg"
        role="img"
        aria-label="日志级别时间分布图"
      >
        {/* Y 轴网格线 */}
        {[0, 0.5, 1].map((ratio) => {
          const y = padTop + plotH * (1 - ratio)
          const val = Math.round(maxTotal * ratio)
          return (
            <g key={ratio}>
              <line
                x1={padLeft}
                x2={width - padRight}
                y1={y}
                y2={y}
                stroke="var(--border)"
                strokeDasharray={ratio === 0 ? undefined : '3 3'}
              />
              <text x={padLeft - 6} y={y + 4} textAnchor="end" className="chart-axis-text">
                {val}
              </text>
            </g>
          )
        })}

        {/* 堆叠柱：底部 error -> warn -> info -> debug/unknown */}
        {buckets.map((b, i) => {
          const x = padLeft + i * slotW + (slotW - barW) / 2
          const selected =
            selectedBucket !== null &&
            selectedBucket.startMs === b.bucketMs &&
            selectedBucket.endMs === b.endMs
          const segments: Array<{ count: number; color: string }> = [
            { count: b.error, color: 'var(--bad)' },
            { count: b.warn, color: 'var(--warn)' },
            { count: b.info, color: 'var(--accent)' },
            { count: b.debug + b.unknown, color: 'var(--border-strong)' },
          ]
          let cursorY = padTop + plotH

          const toggleBucket = () => {
            if (onSelectBucket !== undefined) {
              onSelectBucket(selected ? null : { startMs: b.bucketMs, endMs: b.endMs })
            }
          }
          const interactive = onSelectBucket !== undefined
          const bucketSummary = `${b.label} · 共 ${b.total} 条（ERROR ${b.error} / WARN ${b.warn} / INFO ${b.info} / DEBUG ${b.debug}）`

          return (
            <g
              key={b.bucketMs}
              className={interactive ? 'chart-bar-clickable' : undefined}
              role={interactive ? 'button' : undefined}
              tabIndex={interactive ? 0 : undefined}
              aria-pressed={interactive ? selected : undefined}
              aria-label={interactive ? `筛选时间桶 ${bucketSummary}` : undefined}
              onClick={interactive ? toggleBucket : undefined}
              onKeyDown={
                interactive
                  ? (e) => {
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault()
                        toggleBucket()
                      }
                    }
                  : undefined
              }
            >
              <title>{bucketSummary}</title>
              {selected && (
                <rect
                  x={x - 2}
                  y={padTop}
                  width={barW + 4}
                  height={plotH}
                  rx={3}
                  fill="var(--accent-soft)"
                  stroke="var(--accent)"
                  strokeWidth={1}
                />
              )}
              {segments.map((seg, si) => {
                if (seg.count <= 0) return null
                const h = Math.max(1.5, (seg.count / maxTotal) * plotH)
                cursorY -= h
                return (
                  <rect
                    key={si}
                    x={x}
                    y={cursorY}
                    width={barW}
                    height={h}
                    rx={1}
                    fill={seg.color}
                  />
                )
              })}
              {i % labelEvery === 0 && (
                <text
                  x={x + barW / 2}
                  y={height - 6}
                  textAnchor="middle"
                  className="chart-axis-text"
                >
                  {b.label}
                </text>
              )}
            </g>
          )
        })}
      </svg>

      <div className="chart-legend small muted">
        <span>
          <i className="legend-dot" style={{ background: 'var(--bad)' }} />
          ERROR
        </span>
        <span>
          <i className="legend-dot" style={{ background: 'var(--warn)' }} />
          WARN
        </span>
        <span>
          <i className="legend-dot" style={{ background: 'var(--accent)' }} />
          INFO
        </span>
        <span>
          <i className="legend-dot" style={{ background: 'var(--border-strong)' }} />
          DEBUG / 其他
        </span>
        {selectedBucket !== null && onSelectBucket !== undefined && (
          <button
            type="button"
            className="btn-sm"
            onClick={() => onSelectBucket(null)}
            style={{ marginLeft: 'auto' }}
          >
            清除时间桶筛选
          </button>
        )}
      </div>
    </div>
  )
}

// ---------------------------------------------------------------- 阶段耗时堆叠条形图

export interface TimingSegment {
  key: string
  label: string
  value: number
  color: string
}

export function StageTimingBar({
  segments,
  total,
  formatValue,
}: {
  segments: readonly TimingSegment[]
  total: number
  formatValue: (v: number) => string
}) {
  const denom = Math.max(total, 1)
  return (
    <div className="timing-bar-track" role="img" aria-label={`总耗时 ${formatValue(total)}`}>
      {segments.map((seg) => {
        if (seg.value <= 0) return null
        const pct = (seg.value / denom) * 100
        return (
          <div
            key={seg.key}
            className="timing-bar-seg"
            style={{ width: `${Math.max(pct, 1.5)}%`, background: seg.color }}
            title={`${seg.label}: ${formatValue(seg.value)} (${pct.toFixed(1)}%)`}
          />
        )
      })}
    </div>
  )
}

// ---------------------------------------------------------------- 多序列实时折线图

export interface LineSeries {
  id: string
  label: string
  color: string
  points: ReadonlyArray<{ tsMs: number; value: number }>
}

export function MultiLineChart({
  title,
  series,
  formatY,
  emptyText = '暂无时序采样数据',
}: {
  title: string
  series: readonly LineSeries[]
  formatY: (v: number) => string
  emptyText?: string
}) {
  const nonEmpty = series.filter((s) => s.points.length > 0)
  if (nonEmpty.length === 0) {
    return (
      <div className="chart-card">
        <div className="status-head">
          <strong>{title}</strong>
        </div>
        <p className="muted small">{emptyText}</p>
      </div>
    )
  }

  let minTs = Number.POSITIVE_INFINITY
  let maxTs = Number.NEGATIVE_INFINITY
  let maxVal = 0
  for (const s of nonEmpty) {
    for (const p of s.points) {
      if (p.tsMs < minTs) minTs = p.tsMs
      if (p.tsMs > maxTs) maxTs = p.tsMs
      if (p.value > maxVal) maxVal = p.value
    }
  }
  const tsSpan = Math.max(maxTs - minTs, 1000)
  const yMax = maxVal > 0 ? maxVal * 1.15 : 1

  const width = 460
  const height = 150
  const padLeft = 52
  const padRight = 12
  const padTop = 10
  const padBottom = 24
  const plotW = width - padLeft - padRight
  const plotH = height - padTop - padBottom

  const toX = (ts: number) => padLeft + ((ts - minTs) / tsSpan) * plotW
  const toY = (v: number) => padTop + plotH - (v / yMax) * plotH

  const fmtTime = (ts: number) => {
    const d = new Date(ts)
    return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}:${String(d.getSeconds()).padStart(2, '0')}`
  }

  return (
    <div className="chart-card">
      <div className="status-head">
        <strong>{title}</strong>
      </div>
      <svg viewBox={`0 0 ${width} ${height}`} className="chart-svg" role="img" aria-label={title}>
        {[0, 0.5, 1].map((ratio) => {
          const y = padTop + plotH * (1 - ratio)
          return (
            <g key={ratio}>
              <line
                x1={padLeft}
                x2={width - padRight}
                y1={y}
                y2={y}
                stroke="var(--border)"
                strokeDasharray={ratio === 0 ? undefined : '3 3'}
              />
              <text x={padLeft - 6} y={y + 4} textAnchor="end" className="chart-axis-text">
                {formatY(yMax * ratio)}
              </text>
            </g>
          )
        })}

        <text x={padLeft} y={height - 6} textAnchor="start" className="chart-axis-text">
          {fmtTime(minTs)}
        </text>
        <text x={width - padRight} y={height - 6} textAnchor="end" className="chart-axis-text">
          {fmtTime(maxTs)}
        </text>

        {nonEmpty.map((s) => {
          const d = s.points
            .map((p, idx) => `${idx === 0 ? 'M' : 'L'}${toX(p.tsMs).toFixed(1)},${toY(p.value).toFixed(1)}`)
            .join(' ')
          const last = s.points[s.points.length - 1]
          return (
            <g key={s.id}>
              <path d={d} fill="none" stroke={s.color} strokeWidth={1.8} strokeLinejoin="round" />
              <circle cx={toX(last.tsMs)} cy={toY(last.value)} r={3} fill={s.color}>
                <title>{`${s.label}: ${formatY(last.value)}`}</title>
              </circle>
            </g>
          )
        })}
      </svg>

      <div className="chart-legend small muted">
        {nonEmpty.map((s) => {
          const last = s.points[s.points.length - 1]
          return (
            <span key={s.id}>
              <i className="legend-dot" style={{ background: s.color }} />
              {s.label}: <strong style={{ color: 'var(--text)' }}>{formatY(last.value)}</strong>
            </span>
          )
        })}
      </div>
    </div>
  )
}
