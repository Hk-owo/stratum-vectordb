import { useMemo, useState } from 'react'
import { useQueries } from '@tanstack/react-query'

import { api } from '../api/client'
import {
  nodeOpsPath,
  useDockerStatus,
  useOpsNodes,
  type DockerNodeLogs,
  type ServiceId,
  type ServiceLogs,
} from '../api/ops'
import { LevelTimelineChart, StageTimingBar, type TimingSegment } from '../components/Charts'
import {
  analyzeLogs,
  formatDurationUs,
  formatTimeMs,
  type InsightCategory,
  type QueryTimingSample,
  type WriteTimingSample,
} from '../observability/logParser'
import { LogView } from './ops/shared'
import { MetricsPanel } from './observability/MetricsPanel'

type ObsTab = 'logs' | 'metrics'
type SourceMode = 'process' | 'docker'
type EventFilter = 'all' | InsightCategory

const CATEGORY_LABEL: Record<InsightCategory, string> = {
  raft: 'Raft 共识',
  index: '索引构建/降级',
  sync: '副本同步',
  gc: 'GC 与清理',
  wal: 'WAL 持久化',
}

function queryTimingSegments(q: QueryTimingSample): TimingSegment[] {
  return [
    { key: 'active', label: 'active', value: q.stages.active, color: '#6b7a99' },
    { key: 'meta', label: 'meta', value: q.stages.meta, color: '#8b5cf6' },
    { key: 'bloom', label: 'bloom', value: q.stages.bloom, color: '#06b6d4' },
    { key: 'search', label: 'HNSW search', value: q.stages.search, color: '#4c9eff' },
    { key: 'filter', label: 'filter', value: q.stages.filter, color: '#e5a13a' },
    { key: 'agg', label: 'agg', value: q.stages.agg, color: '#ec4899' },
    { key: 'read', label: 'doc read', value: q.stages.read, color: '#35c46b' },
    { key: 'other', label: 'other', value: q.stages.other, color: '#344159' },
  ]
}

function writeTimingSegments(w: WriteTimingSample): TimingSegment[] {
  return [
    { key: 'gate', label: 'storage gate', value: w.stages.gate, color: '#e5a13a' },
    { key: 'convert', label: 'convert', value: w.stages.convert, color: '#06b6d4' },
    { key: 'execute', label: 'coordinator execute', value: w.stages.execute, color: '#4c9eff' },
    { key: 'other', label: 'other', value: w.stages.other, color: '#344159' },
  ]
}

/**
 * 监控洞察页：
 *   - 第一层「日志洞察」：基于现有结构化日志的事件流、错误波形、Raft/索引/同步洞察与耗时拆解
 *   - 第二层「实时指标与路由」：基于 /ops/metrics 的多节点健康矩阵、时序趋势图与 Router 熔断状态
 */
export function Observability() {
  const [tab, setTab] = useState<ObsTab>('logs')

  return (
    <div className="page">
      <div className="toolbar">
        <div className="pill-tabs" role="tablist" aria-label="监控洞察视图切换">
          <button
            type="button"
            role="tab"
            className="pill-tab"
            aria-selected={tab === 'logs'}
            onClick={() => setTab('logs')}
          >
            日志洞察（事件与耗时）
          </button>
          <button
            type="button"
            role="tab"
            className="pill-tab"
            aria-selected={tab === 'metrics'}
            onClick={() => setTab('metrics')}
          >
            实时指标与路由熔断
          </button>
        </div>
      </div>

      {tab === 'logs' ? <LogInsightsPanel /> : <MetricsPanel />}
    </div>
  )
}

function LogInsightsPanel() {
  const [sourceMode, setSourceMode] = useState<SourceMode>('process')
  const [service, setService] = useState<ServiceId>('stratum')
  const [linesLimit, setLinesLimit] = useState<number>(500)
  const [pollMs, setPollMs] = useState<number>(0)
  const [eventFilter, setEventFilter] = useState<EventFilter>('all')
  const [selectedBucketMs, setSelectedBucketMs] = useState<number | null>(null)
  const [logKeyword, setLogKeyword] = useState('')

  const nodesQuery = useOpsNodes()
  const dockerQuery = useDockerStatus(pollMs > 0 ? pollMs : 15000, sourceMode === 'docker')

  const onlineNodes = useMemo(
    () => (nodesQuery.data?.nodes ?? []).filter((n) => n.local === true || n.online === true),
    [nodesQuery.data],
  )
  const localId = nodesQuery.data?.local_node_id ?? null

  const dockerNodes = useMemo(() => dockerQuery.data?.nodes ?? [], [dockerQuery.data])

  const processLogQueries = useQueries({
    queries:
      sourceMode === 'process'
        ? onlineNodes.map((n) => ({
            queryKey: ['obs-proc-log', n.id, service, linesLimit] as const,
            queryFn: async () => {
              const data = await api.get<ServiceLogs>(
                nodeOpsPath(n.id, localId, `/logs/${service}`) + `?lines=${linesLimit}`,
              )
              return { source: `node ${n.id} · ${service}`, lines: data.lines }
            },
            refetchInterval: pollMs > 0 ? pollMs : false,
            retry: false,
          }))
        : [],
  })

  const dockerLogQueries = useQueries({
    queries:
      sourceMode === 'docker'
        ? dockerNodes.map((n) => ({
            queryKey: ['obs-docker-log', n.id, linesLimit] as const,
            queryFn: async () => {
              const data = await api.get<DockerNodeLogs>(
                `/ops/docker/logs/${n.id}?lines=${linesLimit}`,
              )
              return {
                source: `docker node ${n.id}${n.tier !== undefined ? ` (${n.tier})` : ''}`,
                lines: data.log.split('\n'),
              }
            },
            refetchInterval: pollMs > 0 ? pollMs : false,
            retry: false,
          }))
        : [],
  })

  const activeQueries = sourceMode === 'process' ? processLogQueries : dockerLogQueries
  const activeSourceLabels = useMemo(
    () =>
      sourceMode === 'process'
        ? onlineNodes.map((n) => `node ${n.id} · ${service}`)
        : dockerNodes.map(
            (n) => `docker node ${n.id}${n.tier !== undefined ? ` (${n.tier})` : ''}`,
          ),
    [sourceMode, onlineNodes, service, dockerNodes],
  )
  const isFetching = activeQueries.some((q) => q.isFetching)

  const { logSources, failedSources } = useMemo(() => {
    const out: Array<{ source: string; lines: readonly string[] }> = []
    const failed: Array<{ source: string; message: string; stale: boolean }> = []
    for (let i = 0; i < activeQueries.length; i++) {
      const q = activeQueries[i]
      const label = activeSourceLabels[i] ?? `source #${i + 1}`
      if (q.data !== undefined) {
        out.push(q.data)
      }
      if (q.error !== null) {
        failed.push({
          source: label,
          message: q.error instanceof Error ? q.error.message : String(q.error),
          stale: q.data !== undefined,
        })
      }
    }
    return { logSources: out, failedSources: failed }
  }, [activeQueries, activeSourceLabels])

  const insights = useMemo(() => analyzeLogs(logSources), [logSources])

  const bucketStepMs = useMemo(() => {
    if (insights.buckets.length >= 2) {
      return insights.buckets[1].bucketMs - insights.buckets[0].bucketMs
    }
    return 60_000
  }, [insights.buckets])

  const filteredEvents = useMemo(() => {
    return insights.events.filter((ev) => {
      if (eventFilter !== 'all' && ev.category !== eventFilter) return false
      if (selectedBucketMs !== null && ev.tsMs !== null) {
        if (ev.tsMs < selectedBucketMs || ev.tsMs >= selectedBucketMs + bucketStepMs) {
          return false
        }
      }
      return true
    })
  }, [insights.events, eventFilter, selectedBucketMs, bucketStepMs])

  const filteredEntries = useMemo(() => {
    return insights.entries.filter((e) => {
      if (selectedBucketMs !== null) {
        if (e.tsMs === null) return false
        if (e.tsMs < selectedBucketMs || e.tsMs >= selectedBucketMs + bucketStepMs) {
          return false
        }
      }
      return true
    })
  }, [insights.entries, selectedBucketMs, bucketStepMs])

  const recentQueryTimings = useMemo(
    () => insights.queryTimings.slice(-12).reverse(),
    [insights.queryTimings],
  )
  const recentWriteTimings = useMemo(
    () => insights.writeTimings.slice(-12).reverse(),
    [insights.writeTimings],
  )

  function refetchAll() {
    void nodesQuery.refetch()
    if (sourceMode === 'docker') void dockerQuery.refetch()
    for (const q of activeQueries) {
      void q.refetch()
    }
  }

  return (
    <div className="page">
      <div className="toolbar">
        <div className="toolbar-group">
          <div className="pill-tabs" role="tablist" aria-label="日志数据源">
            <button
              type="button"
              role="tab"
              className="pill-tab"
              aria-selected={sourceMode === 'process'}
              onClick={() => {
                setSourceMode('process')
                setSelectedBucketMs(null)
              }}
            >
              本地/集群进程日志 ({onlineNodes.length})
            </button>
            <button
              type="button"
              role="tab"
              className="pill-tab"
              aria-selected={sourceMode === 'docker'}
              onClick={() => {
                setSourceMode('docker')
                setSelectedBucketMs(null)
              }}
            >
              Docker 集群日志 ({dockerNodes.length})
            </button>
          </div>

          {sourceMode === 'process' && (
            <label className="kb-picker small">
              <span className="muted">服务</span>
              <select
                value={service}
                onChange={(e) => {
                  setService(e.target.value as ServiceId)
                  setSelectedBucketMs(null)
                }}
              >
                <option value="stratum">stratum</option>
                <option value="vecstore">vecstore</option>
                <option value="embed">embed</option>
              </select>
            </label>
          )}
        </div>

        <div className="toolbar-group">
          <label className="kb-picker small">
            <span className="muted">每节点行数</span>
            <select value={linesLimit} onChange={(e) => setLinesLimit(Number(e.target.value))}>
              <option value={300}>300</option>
              <option value={500}>500</option>
              <option value={1000}>1000</option>
              <option value={2000}>2000</option>
            </select>
          </label>
          <label className="kb-picker small">
            <span className="muted">自动刷新</span>
            <select value={pollMs} onChange={(e) => setPollMs(Number(e.target.value))}>
              <option value={0}>关闭</option>
              <option value={5000}>每 5 秒</option>
              <option value={15000}>每 15 秒</option>
            </select>
          </label>
          <button type="button" disabled={isFetching} onClick={refetchAll}>
            {isFetching ? '采集中…' : '立即刷新'}
          </button>
        </div>
      </div>

      {sourceMode === 'process' && nodesQuery.error !== null && (
        <p className="error-box">
          读取集群节点列表失败：
          {nodesQuery.error instanceof Error ? nodesQuery.error.message : String(nodesQuery.error)}
          {nodesQuery.data !== undefined && '（当前显示为上次缓存的节点列表）'}
        </p>
      )}

      {sourceMode === 'docker' && dockerQuery.error !== null && (
        <p className="error-box">
          读取 Docker 集群状态失败：
          {dockerQuery.error instanceof Error
            ? dockerQuery.error.message
            : String(dockerQuery.error)}
          {dockerQuery.data !== undefined && '（当前显示为上次缓存的容器列表）'}
        </p>
      )}

      {failedSources.length > 0 && (
        <div className="error-box">
          <strong>部分日志来源采集失败（{failedSources.length}）：</strong>
          <ul className="status-list small" style={{ marginTop: 4 }}>
            {failedSources.map((f) => (
              <li key={f.source}>
                <code>{f.source}</code>：{f.message}
                {f.stale && '（刷新失败，当前保留上次缓存数据）'}
              </li>
            ))}
          </ul>
        </div>
      )}

      {/* KPI 总览 */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <span className="kpi-label">已解析日志</span>
          <span className="kpi-value">{insights.entries.length}</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">ERROR</span>
          <span
            className="kpi-value"
            style={{ color: insights.levelCounts.error > 0 ? 'var(--bad)' : 'var(--ok)' }}
          >
            {insights.levelCounts.error}
          </span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">WARN</span>
          <span
            className="kpi-value"
            style={{ color: insights.levelCounts.warn > 0 ? 'var(--warn)' : 'var(--text)' }}
          >
            {insights.levelCounts.warn}
          </span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">关键系统事件</span>
          <span className="kpi-value">{insights.events.length}</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">耗时拆解样本</span>
          <span className="kpi-value">
            {insights.queryTimings.length + insights.writeTimings.length}
          </span>
        </div>
      </div>

      {/* 日志级别时间分布图 */}
      <div className="status-section">
        <div className="status-head">
          <strong>日志级别时间分布（点击柱子联动筛选）</strong>
          <span className="chip">{logSources.length} 个来源</span>
        </div>
        <LevelTimelineChart
          buckets={insights.buckets}
          selectedBucketMs={selectedBucketMs}
          onSelectBucket={setSelectedBucketMs}
        />
      </div>

      {/* 索引构建、降级与 GC 统计 */}
      <div className="status-section">
        <div className="status-head">
          <strong>索引生命周期与 GC 行为摘要</strong>
        </div>
        <div className="toolbar-group">
          <span className="chip ok">增量复用：{insights.indexSummary.appendReuse}</span>
          <span className="chip">从头构建：{insights.indexSummary.fromScratch}</span>
          <span className="chip">量化重建：{insights.indexSummary.fullRebuild}</span>
          <span className={`chip ${insights.indexSummary.failed > 0 ? 'bad' : ''}`}>
            构建失败：{insights.indexSummary.failed}
          </span>
          <span className={`chip ${insights.indexSummary.bruteForceFallbacks > 0 ? 'warn' : ''}`}>
            暴力扫描降级：{insights.indexSummary.bruteForceFallbacks}
          </span>
          <span className={`chip ${insights.indexSummary.lruOverCapacity > 0 ? 'warn' : ''}`}>
            LRU 超限：{insights.indexSummary.lruOverCapacity}
          </span>
          <span className="chip ok">死向量 GC：{insights.indexSummary.gcCollected}</span>
          <span className={`chip ${insights.indexSummary.gcSkipped > 0 ? 'warn' : ''}`}>
            GC 跳过：{insights.indexSummary.gcSkipped}
          </span>
        </div>
      </div>

      {/* Raft 选主与主从切换时间轴 */}
      <div className="status-section">
        <div className="status-head">
          <strong>Raft 共识与选主时间轴</strong>
          <span className="chip">{insights.raftEvents.length}</span>
        </div>
        {insights.raftEvents.length === 0 ? (
          <p className="muted small">当前日志窗口内未观测到选主、切主或快照事件。</p>
        ) : (
          <div className="event-timeline">
            {insights.raftEvents.map((ev) => (
              <div key={ev.id} className={`event-item event-item-${ev.severity}`}>
                <span className="log-ts mono">{formatTimeMs(ev.tsMs)}</span>
                <span className="chip">{ev.source}</span>
                <strong>{ev.title}</strong>
                {ev.term !== undefined && <span className="chip accent">term {ev.term}</span>}
                <span className="muted">{ev.summary}</span>
              </div>
            ))}
          </div>
        )}
      </div>

      {/* 检索与写入阶段耗时拆解 */}
      <div className="chart-grid">
        <div className="status-section">
          <div className="status-head">
            <strong>检索阶段耗时瀑布（query: stage timings）</strong>
            <span className="chip">{insights.queryTimings.length}</span>
          </div>
          {recentQueryTimings.length === 0 ? (
            <p className="muted small">
              当前日志中无检索耗时样本（将节点日志级别调为 <code>debug</code> 后自动采集）。
            </p>
          ) : (
            <>
              <div className="chart-legend small muted">
                <span>
                  <i className="legend-dot" style={{ background: '#4c9eff' }} />
                  HNSW search
                </span>
                <span>
                  <i className="legend-dot" style={{ background: '#06b6d4' }} />
                  bloom
                </span>
                <span>
                  <i className="legend-dot" style={{ background: '#e5a13a' }} />
                  filter
                </span>
                <span>
                  <i className="legend-dot" style={{ background: '#35c46b' }} />
                  doc read
                </span>
                <span>
                  <i className="legend-dot" style={{ background: '#8b5cf6' }} />
                  meta
                </span>
              </div>
              <div className="timing-list">
                {recentQueryTimings.map((q) => (
                  <div key={q.id} className="timing-row">
                    <div className="timing-meta">
                      <span>
                        <span className="log-ts mono">{formatTimeMs(q.tsMs)}</span>{' '}
                        <code>{q.kbId}</code>{' '}
                        <span className="muted">
                          topK={q.topK} · cand={q.candidates} · hit={q.vcmHit}
                        </span>
                      </span>
                      <strong className="mono">{formatDurationUs(q.totalUs)}</strong>
                    </div>
                    <StageTimingBar
                      segments={queryTimingSegments(q)}
                      total={q.totalUs}
                      formatValue={formatDurationUs}
                    />
                  </div>
                ))}
              </div>
            </>
          )}
        </div>

        <div className="status-section">
          <div className="status-head">
            <strong>写入阶段耗时瀑布（create version timings）</strong>
            <span className="chip">{insights.writeTimings.length}</span>
          </div>
          {recentWriteTimings.length === 0 ? (
            <p className="muted small">
              当前日志中无写入耗时样本（将节点日志级别调为 <code>debug</code> 后自动采集）。
            </p>
          ) : (
            <>
              <div className="chart-legend small muted">
                <span>
                  <i className="legend-dot" style={{ background: '#e5a13a' }} />
                  gate
                </span>
                <span>
                  <i className="legend-dot" style={{ background: '#06b6d4' }} />
                  convert
                </span>
                <span>
                  <i className="legend-dot" style={{ background: '#4c9eff' }} />
                  coordinator execute
                </span>
              </div>
              <div className="timing-list">
                {recentWriteTimings.map((w) => (
                  <div key={w.id} className="timing-row">
                    <div className="timing-meta">
                      <span>
                        <span className="log-ts mono">{formatTimeMs(w.tsMs)}</span>{' '}
                        <code>{w.kbId}</code> <code>v{w.versionId}</code>{' '}
                        <span className="muted">changes={w.changes}</span>
                      </span>
                      <strong className="mono">{formatDurationUs(w.totalUs)}</strong>
                    </div>
                    <StageTimingBar
                      segments={writeTimingSegments(w)}
                      total={w.totalUs}
                      formatValue={formatDurationUs}
                    />
                  </div>
                ))}
              </div>
            </>
          )}
        </div>
      </div>

      {/* 关键系统事件流 */}
      <div className="status-section">
        <div className="toolbar">
          <div className="status-head">
            <strong>系统关键事件流</strong>
            <span className="chip">{filteredEvents.length}</span>
          </div>
          <div className="toolbar-group">
            {(
              [
                ['all', '全部'],
                ['raft', 'Raft'],
                ['index', '索引'],
                ['sync', '同步'],
                ['gc', 'GC'],
                ['wal', 'WAL'],
              ] as const
            ).map(([cat, label]) => (
              <button
                key={cat}
                type="button"
                className={`btn-sm ${eventFilter === cat ? 'btn-primary' : ''}`}
                onClick={() => setEventFilter(cat)}
              >
                {label}
              </button>
            ))}
          </div>
        </div>
        {filteredEvents.length === 0 ? (
          <p className="muted small">当前筛选条件下无关键系统事件。</p>
        ) : (
          <div className="event-timeline">
            {filteredEvents
              .slice()
              .reverse()
              .map((ev) => (
                <div key={ev.id} className={`event-item event-item-${ev.severity}`}>
                  <span className="log-ts mono">{formatTimeMs(ev.tsMs)}</span>
                  <span className="chip">{ev.source}</span>
                  <span className="chip accent">{CATEGORY_LABEL[ev.category]}</span>
                  <strong>{ev.title}</strong>
                  <span className="muted">{ev.summary}</span>
                </div>
              ))}
          </div>
        )}
      </div>

      {/* 聚合结构化日志流 */}
      <div className="status-section">
        <div className="toolbar">
          <div className="status-head">
            <strong>多节点聚合日志流</strong>
            <span className="chip">{filteredEntries.length}</span>
          </div>
          <input
            type="search"
            value={logKeyword}
            placeholder="过滤关键字 / 节点 / kb_id…"
            style={{ padding: '4px 8px', fontSize: 12, width: 220 }}
            onChange={(e) => setLogKeyword(e.target.value)}
          />
        </div>
        <LogView entries={filteredEntries} filter={logKeyword} showSource />
      </div>
    </div>
  )
}
