/**
 * 监控洞察页（Observability）与实时指标面板（MetricsPanel）渲染测试。
 *
 * 沿用 SystemStatus.test.tsx / Ops.test.tsx 的零 DOM 依赖 SSR 渲染模式：
 * 预置 QueryClient 缓存，直接验证关键视觉元素、节点来源标签、熔断三态与错误提示。
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderToStaticMarkup } from 'react-dom/server'
import { describe, expect, it } from 'vitest'

import { opsQk, type ClusterMetricsSnapshot, type NodesResponse } from '../api/ops'
import { MetricsPanel } from './observability/MetricsPanel'
import { Observability } from './Observability'

function renderWithCache(node: React.ReactElement, setup?: (qc: QueryClient) => void): string {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  setup?.(qc)
  return renderToStaticMarkup(<QueryClientProvider client={qc}>{node}</QueryClientProvider>)
}

describe('Observability & MetricsPanel', () => {
  it('渲染多节点日志洞察：来源标签、Raft 选主事件与索引摘要', () => {
    const baseTs = 1735732800
    const nodes: NodesResponse = {
      local_node_id: 1,
      nodes: [
        { id: 1, gateway_addr: 'http://127.0.0.1:8081', local: true, online: true },
        { id: 2, gateway_addr: 'http://127.0.0.1:8082', local: false, online: true },
      ],
    }

    const html = renderWithCache(<Observability />, (qc) => {
      qc.setQueryData(opsQk.nodes, nodes)
      qc.setQueryData(['obs-proc-log', 1, 'stratum', 500], {
        source: 'node 1 · stratum',
        lines: [
          JSON.stringify({ level: 'info', ts: baseTs, msg: 'became leader', node_id: 1, term: 3 }),
        ],
      })
      qc.setQueryData(['obs-proc-log', 2, 'stratum', 500], {
        source: 'node 2 · stratum',
        lines: [
          JSON.stringify({
            level: 'info',
            ts: baseTs + 5,
            msg: 'index: answering by scanning a version whose index is not built yet',
            kb_id: 'kb-demo',
            version_id: 4,
          }),
        ],
      })
    })

    expect(html).toContain('日志洞察（事件与耗时）')
    expect(html).toContain('实时指标与路由熔断')
    expect(html).toContain('当选 Leader')
    expect(html).toContain('term 3')
    expect(html).toContain('暴力扫描降级：1')
    expect(html).toContain('node 1 · stratum')
    expect(html).toContain('node 2 · stratum')
  })

  it('未配置指标端点时展示开启指引', () => {
    const emptySnap: ClusterMetricsSnapshot = {
      collected_at: '',
      configured: false,
      nodes: [],
      router: { configured: false, online: false, history: [] },
    }
    const html = renderWithCache(<MetricsPanel />, (qc) => {
      qc.setQueryData(opsQk.metrics, emptySnap)
    })

    expect(html).toContain('尚未配置指标采集端点')
    expect(html).toContain('-router-metrics-addr')
  })

  it('渲染多节点健康矩阵与 Router 上游三态熔断器（closed / half-open / open）', () => {
    const snap: ClusterMetricsSnapshot = {
      collected_at: '2027-01-01T20:00:00Z',
      configured: true,
      nodes: [
        {
          id: 'node-1',
          addr: 'http://127.0.0.1:9091',
          online: true,
          current: {
            ts_ms: 1798806568000,
            qps: 42.5,
            error_rate: 0.02,
            p95_ms: 12.3,
            avg_ms: 4.1,
            loaded_indexes: 5,
            chunk_store_bytes: 2097152,
            mem_alloc_bytes: 10485760,
            goroutines: 64,
          },
          history: [
            {
              ts_ms: 1798806563000,
              qps: 40,
              error_rate: 0,
              p95_ms: 10,
              avg_ms: 4,
              loaded_indexes: 5,
              chunk_store_bytes: 2097152,
              mem_alloc_bytes: 10485760,
              goroutines: 60,
            },
            {
              ts_ms: 1798806568000,
              qps: 42.5,
              error_rate: 0.02,
              p95_ms: 12.3,
              avg_ms: 4.1,
              loaded_indexes: 5,
              chunk_store_bytes: 2097152,
              mem_alloc_bytes: 10485760,
              goroutines: 64,
            },
          ],
        },
      ],
      router: {
        configured: true,
        addr: 'http://127.0.0.1:9099',
        online: true,
        history: [],
        status: {
          timestamp: '2027-01-01T20:00:00Z',
          open_breakers: 1,
          control_nodes: [
            {
              addr: '127.0.0.1:17000',
              layer: 'control',
              breaker_state: 'closed',
              window_failures: 0,
              window_total: 10,
              inflight: 1,
            },
            {
              addr: '127.0.0.1:17001',
              layer: 'control',
              breaker_state: 'half-open',
              window_failures: 2,
              window_total: 5,
              inflight: 0,
            },
          ],
          storage_nodes: [
            {
              addr: '127.0.0.1:17100',
              layer: 'storage',
              breaker_state: 'open',
              window_failures: 5,
              window_total: 5,
              inflight: 0,
            },
          ],
        },
      },
    }

    const html = renderWithCache(<MetricsPanel />, (qc) => {
      qc.setQueryData(opsQk.metrics, snap)
    })

    expect(html).toContain('node-1')
    expect(html).toContain('42.5')
    expect(html).toContain('12.3 ms')
    expect(html).toContain('打开熔断器：1')
    expect(html).toContain('chip ok">closed')
    expect(html).toContain('chip warn">half-open')
    expect(html).toContain('chip bad">open')
  })
})
