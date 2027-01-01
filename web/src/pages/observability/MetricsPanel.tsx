import { useMemo, useState } from 'react'

import { useClusterMetrics, type RouterUpstreamNode } from '../../api/ops'
import { MultiLineChart, type LineSeries } from '../../components/Charts'

const SERIES_COLORS = ['#4c9eff', '#35c46b', '#e5a13a', '#a855f7', '#06b6d4', '#ec4899']

function formatBytes(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return '0 B'
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB']
  let v = n
  let u = 0
  while (v >= 1024 && u < units.length - 1) {
    v /= 1024
    u += 1
  }
  return `${v.toFixed(u === 0 ? 0 : 1)} ${units[u]}`
}

function breakerChipClass(state: string): string {
  switch (state) {
    case 'closed':
      return 'chip ok'
    case 'half-open':
      return 'chip warn'
    case 'open':
      return 'chip bad'
    default:
      return 'chip'
  }
}

function UpstreamTable({ title, nodes }: { title: string; nodes: readonly RouterUpstreamNode[] }) {
  if (nodes.length === 0) return null
  return (
    <div style={{ marginTop: 8 }}>
      <div className="muted small" style={{ marginBottom: 6 }}>
        {title}（{nodes.length}）
      </div>
      <div className="table-wrap">
        <table className="queue-table">
          <thead>
            <tr>
              <th>上游地址</th>
              <th>熔断状态</th>
              <th>窗口失败 / 总数</th>
              <th>在途请求 (In-flight)</th>
            </tr>
          </thead>
          <tbody>
            {nodes.map((n) => (
              <tr key={`${n.layer}-${n.addr}`}>
                <td>
                  <code>{n.addr}</code>
                </td>
                <td>
                  <span className={breakerChipClass(n.breaker_state)}>{n.breaker_state}</span>
                </td>
                <td className="mono small">
                  {n.window_failures} / {n.window_total}
                </td>
                <td className="mono small">{n.inflight}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  )
}

/**
 * 第二层：基于 Gateway /ops/metrics 聚合的多节点实时指标趋势 + Router 熔断器状态面板。
 */
export function MetricsPanel() {
  const [pollMs, setPollMs] = useState<number>(5000)
  const metrics = useClusterMetrics(pollMs, true)

  const snap = metrics.data

  const qpsSeries: LineSeries[] = useMemo(() => {
    if (snap === undefined) return []
    const out: LineSeries[] = snap.nodes.map((n, i) => ({
      id: n.id,
      label: n.id,
      color: SERIES_COLORS[i % SERIES_COLORS.length],
      points: n.history.map((h) => ({ tsMs: h.ts_ms, value: h.qps })),
    }))
    if (snap.router.configured && snap.router.history.length > 0) {
      out.push({
        id: 'router',
        label: 'router',
        color: '#f43f5e',
        points: snap.router.history.map((h) => ({ tsMs: h.ts_ms, value: h.qps })),
      })
    }
    return out
  }, [snap])

  const p95Series: LineSeries[] = useMemo(() => {
    if (snap === undefined) return []
    const out: LineSeries[] = snap.nodes.map((n, i) => ({
      id: n.id,
      label: n.id,
      color: SERIES_COLORS[i % SERIES_COLORS.length],
      points: n.history.map((h) => ({ tsMs: h.ts_ms, value: h.p95_ms })),
    }))
    if (snap.router.configured && snap.router.history.length > 0) {
      out.push({
        id: 'router',
        label: 'router',
        color: '#f43f5e',
        points: snap.router.history.map((h) => ({ tsMs: h.ts_ms, value: h.p95_ms })),
      })
    }
    return out
  }, [snap])

  const memSeries: LineSeries[] = useMemo(() => {
    if (snap === undefined) return []
    return snap.nodes.map((n, i) => ({
      id: n.id,
      label: n.id,
      color: SERIES_COLORS[i % SERIES_COLORS.length],
      points: n.history.map((h) => ({ tsMs: h.ts_ms, value: h.mem_alloc_bytes / (1024 * 1024) })),
    }))
  }, [snap])

  return (
    <div className="page">
      <div className="toolbar">
        <div className="toolbar-group">
          <strong>实时指标与路由监控</strong>
          {snap?.collected_at !== undefined && snap.collected_at !== '' && (
            <span className="muted small">最近采集：{snap.collected_at}</span>
          )}
        </div>
        <div className="toolbar-group">
          <label className="kb-picker small">
            <span className="muted">自动刷新</span>
            <select value={pollMs} onChange={(e) => setPollMs(Number(e.target.value))}>
              <option value={0}>关闭</option>
              <option value={5000}>每 5 秒</option>
              <option value={15000}>每 15 秒</option>
            </select>
          </label>
          <button type="button" disabled={metrics.isFetching} onClick={() => void metrics.refetch()}>
            {metrics.isFetching ? '刷新中…' : '立即刷新'}
          </button>
        </div>
      </div>

      {metrics.error !== null && (
        <p className="error-box">
          读取指标失败：{metrics.error instanceof Error ? metrics.error.message : String(metrics.error)}
        </p>
      )}

      {snap !== undefined && !snap.configured && (
        <div className="status-section">
          <div className="status-head">
            <strong>尚未配置指标采集端点</strong>
            <span className="chip warn">未启用</span>
          </div>
          <p className="muted small">
            当前 Gateway 未配置任何节点 <code>/metrics</code> 或 Router 指标地址。开启方式：
          </p>
          <ul className="status-list small muted">
            <li>
              节点侧：在节点配置中设置 <code>node.metrics_addr: &quot;127.0.0.1:9091&quot;</code>
            </li>
            <li>
              Router 侧：启动 <code>stratum-router</code> 时传入{' '}
              <code>-metrics-addr 127.0.0.1:9099</code>
            </li>
            <li>
              Gateway 侧：启动 <code>stratum-gateway</code> 时传入{' '}
              <code>-node-metrics-addrs node1=127.0.0.1:9091</code> 与{' '}
              <code>-router-metrics-addr 127.0.0.1:9099</code>（或在 <code>run/console.yaml</code>{' '}
              中配置 <code>metrics_addr</code> / <code>router_metrics_addr</code>）
            </li>
          </ul>
        </div>
      )}

      {snap !== undefined && snap.configured && (
        <>
          {/* 集群节点横向健康矩阵 */}
          <div className="status-section">
            <div className="status-head">
              <strong>集群节点实时健康矩阵</strong>
              <span className="chip">{snap.nodes.length}</span>
            </div>
            {snap.nodes.length === 0 ? (
              <p className="muted small">未配置节点 metrics 地址。</p>
            ) : (
              <div className="table-wrap">
                <table className="queue-table">
                  <thead>
                    <tr>
                      <th>节点</th>
                      <th>状态</th>
                      <th>QPS</th>
                      <th>错误率</th>
                      <th>P95 延迟</th>
                      <th>已载入索引</th>
                      <th>Chunk 存储</th>
                      <th>Go 堆内存</th>
                      <th>Goroutines</th>
                    </tr>
                  </thead>
                  <tbody>
                    {snap.nodes.map((n) => (
                      <tr key={n.id}>
                        <td>
                          <code>{n.id}</code>{' '}
                          <span className="muted small">({n.addr})</span>
                        </td>
                        <td>
                          <span className={`chip ${n.online ? 'ok' : 'bad'}`}>
                            {n.online ? '在线' : '不可达'}
                          </span>
                          {n.error !== undefined && n.error !== '' && (
                            <span className="muted small"> {n.error}</span>
                          )}
                        </td>
                        <td className="mono small">
                          {n.current !== undefined ? n.current.qps.toFixed(1) : '—'}
                        </td>
                        <td className="mono small">
                          {n.current !== undefined
                            ? `${(n.current.error_rate * 100).toFixed(1)}%`
                            : '—'}
                        </td>
                        <td className="mono small">
                          {n.current !== undefined ? `${n.current.p95_ms.toFixed(1)} ms` : '—'}
                        </td>
                        <td className="mono small">
                          {n.current !== undefined ? n.current.loaded_indexes : '—'}
                        </td>
                        <td className="mono small">
                          {n.current !== undefined
                            ? formatBytes(n.current.chunk_store_bytes)
                            : '—'}
                        </td>
                        <td className="mono small">
                          {n.current !== undefined ? formatBytes(n.current.mem_alloc_bytes) : '—'}
                        </td>
                        <td className="mono small">
                          {n.current !== undefined ? n.current.goroutines : '—'}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>

          {/* 多节点时序折线图 */}
          <div className="chart-grid">
            <MultiLineChart
              title="gRPC QPS 趋势"
              series={qpsSeries}
              formatY={(v) => `${v.toFixed(1)}/s`}
            />
            <MultiLineChart
              title="gRPC P95 延迟趋势"
              series={p95Series}
              formatY={(v) => `${v.toFixed(1)} ms`}
            />
            <MultiLineChart
              title="Go 堆内存占用趋势"
              series={memSeries}
              formatY={(v) => `${v.toFixed(1)} MiB`}
            />
          </div>

          {/* Router 熔断器与上游负载面板 */}
          <div className="status-section">
            <div className="status-head">
              <strong>服务站（Router）上游熔断器与负载</strong>
              {!snap.router.configured ? (
                <span className="chip">未配置</span>
              ) : (
                <>
                  <span className={`chip ${snap.router.online ? 'ok' : 'bad'}`}>
                    {snap.router.online ? '在线' : '不可达'}
                  </span>
                  {snap.router.status !== undefined && (
                    <span
                      className={`chip ${snap.router.status.open_breakers > 0 ? 'bad' : 'ok'}`}
                    >
                      打开熔断器：{snap.router.status.open_breakers}
                    </span>
                  )}
                  {snap.router.current !== undefined && (
                    <span className="muted small">
                      QPS {snap.router.current.qps.toFixed(1)} · P95{' '}
                      {snap.router.current.p95_ms.toFixed(1)} ms · Goroutines{' '}
                      {snap.router.current.goroutines}
                    </span>
                  )}
                </>
              )}
            </div>

            {snap.router.error !== undefined && snap.router.error !== '' && (
              <p className="error-box">Router 采集异常：{snap.router.error}</p>
            )}

            {snap.router.status !== undefined && (
              <>
                <UpstreamTable title="控制层上游" nodes={snap.router.status.control_nodes} />
                <UpstreamTable title="存储层上游" nodes={snap.router.status.storage_nodes} />
              </>
            )}
          </div>
        </>
      )}
    </div>
  )
}
