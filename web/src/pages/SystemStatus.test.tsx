/**
 * 系统状态页的渲染冒烟测试。
 *
 * 为什么是渲染而不是交互：这一页的目的是"把需要动作的状态摆出来"，而两个 action
 * 按钮的**存在**本身就是可运维性的一部分——没有它们，§10.1 判死的版本只能靠手工发
 * RPC。点击 + 二次确认 + mutation 入参要 DOM 与事件，那需要 jsdom 与 testing-library；
 * 这里先用服务端渲染钉住"数据到了就会画出来、按钮在、两侧都画得出来"，与
 * Ops.test.tsx 同一种取舍（首屏白屏这类错误在 SSR 里一样会抛）。
 *
 * 数据全部预置进 query cache（而不是打网关）：断言的是渲染逻辑，不依赖后端，也不受
 * 集群当前状态影响。
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderToString } from 'react-dom/server'
import { describe, expect, it } from 'vitest'

import { HealthStatus, type GetSystemStatusResponse } from '../api/gen/admin'
import { qk } from '../api/queries'
import { SystemStatus } from './SystemStatus'

function status(): GetSystemStatusResponse {
  return {
    health: { status: HealthStatus.HEALTH_STATUS_DEGRADED, details: 'versions need action' },
    delete_failed_kbs: [],
    wal_alerts: [],
    resource_usage: undefined,
    deleting_versions: [],
    data_missing_versions: [],
    failed_permanent_versions: [
      {
        kb_id: 'kb-data-side',
        version_id: '9',
        reason: 'no reachable replica holds the data',
        failure_count: 5,
      },
    ],
    gc_blocked_versions: [],
    reclaim: undefined,
    node_state: undefined,
    version_states: [],
    index_build_failures: [
      {
        kb_id: 'kb-index-circuit',
        version_id: '7',
        failure_count: 3,
        last_error: 'vecstore rejected vector dimension',
        retry_after_unix: '1900000000',
        deterministic: true,
        node_id: '11',
      },
    ],
  }
}

function render(): string {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  qc.setQueryData(qk.systemStatus, status())
  return renderToString(
    <QueryClientProvider client={qc}>
      <SystemStatus />
    </QueryClientProvider>,
  )
}

describe('SystemStatus', () => {
  it('把判死的数据版本与本机索引构建熔断画出来', () => {
    const html = render()
    expect(html).toContain('永久失败')
    expect(html).toContain('kb-data-side')
    expect(html).toContain('no reachable replica holds the data')
    expect(html).toContain('kb-index-circuit')
    expect(html).toContain('vecstore rejected vector dimension')
    expect(html).toContain('确定性失败')
  })

  it('给出运维动作：重建索引与放弃', () => {
    const html = render()
    expect(html).toContain('重建索引')
    expect(html).toContain('放弃')
  })

  it('渲染新增的 node_state、version_states、reclaim 与存储目录', () => {
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    qc.setQueryData(qk.systemStatus, {
      ...status(),
      node_state: {
        state: 'SERVING',
        since: '2026-11-19T00:00:00Z',
        redundancy: 'DEGRADED',
        redundancy_detail: '2 of 3 replicas live',
        actions: ['building 1 index(es)'],
      },
      version_states: [
        {
          kb_id: 'kb-1',
          version_id: '3',
          state: 'BUILDING',
          since: '2026-11-19T00:00:01Z',
          detail: '',
        },
      ],
      reclaim: {
        judgement_available: true,
        blocked: [
          {
            kb_id: 'kb-blocked',
            blockers: [{ reason: 'unreachable', address: '127.0.0.1:7102' }],
          },
        ],
      },
    } satisfies GetSystemStatusResponse)
    qc.setQueryData(qk.storageDirectory, {
      revision: '12',
      nodes: [{ node_id: '1', address: '127.0.0.1:7100', management_state: 'active' }],
      placements: [],
      tombstones: [],
      active_versions: {},
      health: {},
      migrations: [],
      service_blocks: {},
      cleanups: [],
    })
    const html = renderToString(
      <QueryClientProvider client={qc}>
        <SystemStatus />
      </QueryClientProvider>,
    )
    expect(html).toContain('SERVING')
    expect(html).toContain('2 of 3 replicas live')
    expect(html).toContain('BUILDING')
    expect(html).toContain('kb-blocked')
    expect(html).toContain('127.0.0.1:7102')
    expect(html).toContain('127.0.0.1:7100')
  })
})
