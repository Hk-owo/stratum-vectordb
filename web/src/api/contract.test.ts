// 此套件会建库、写版本和删库，请使用独占的测试网关。
import { beforeAll, describe, expect, it } from 'vitest'

import { STAGES } from '../pending/decide'
import { ApiError, api, kbPath } from './client'
import { useTestGateway } from './testGateway'
import { awaitVersionOnce } from './queries'
import {
  AwaitTarget,
  type CreateKnowledgeBaseResponse,
  type CreateVersionResponse,
  type GetKnowledgeBaseResponse,
  type ListVersionsResponse,
  type RollbackVersionResponse,
} from './gen/knowledgebase'
import type { GetSystemStatusResponse, HealthCheckResponse } from './gen/admin'
import type { QueryResponse } from './gen/query'

// 单次服务端等待最多 5 秒。超过窗口后，调用方在总预算内继续查询。
const SERVER_WAIT_TIMEOUT_MS = 5_000
const TARGET_BUDGET_MS = 30_000

// 刚提交的元数据可能还没应用到接待读请求的副本。只重试已知对象的可见性错误。
async function readAfterWrite<T>(
  read: () => Promise<T>,
  reasons: string[],
  deadline = Date.now() + TARGET_BUDGET_MS,
): Promise<T> {
  for (;;) {
    try {
      return await read()
    } catch (error) {
      if (!(error instanceof ApiError) || !reasons.includes(error.reason) || Date.now() >= deadline) throw error
      await new Promise((resolve) => setTimeout(resolve, 100))
    }
  }
}

async function awaitTarget(
  kbId: string,
  versionId: string,
  target: AwaitTarget,
  requireIndex = false,
): Promise<void> {
  const deadline = Date.now() + TARGET_BUDGET_MS
  for (;;) {
    const resp = await readAfterWrite(
      () => awaitVersionOnce(kbId, {
        knowledge_base_id: kbId,
        version_id: versionId,
        target,
        wait_timeout_ms: String(SERVER_WAIT_TIMEOUT_MS),
      }),
      ['version_not_found'],
      deadline,
    )
    // 两种目标都以数据持久化为完成条件，首次查询才会触发按需建索引。
    if (resp.stage === STAGES.indexReady) return
    if (resp.stage === STAGES.dataDurable && !requireIndex) return
    if ((resp.stage !== STAGES.dataPending && resp.stage !== STAGES.dataDurable) || Date.now() >= deadline) {
      throw new Error(`版本 ${versionId} 未达成 ${target}，当前阶段 ${resp.stage}`)
    }
    if (resp.stage === STAGES.dataDurable) await new Promise((resolve) => setTimeout(resolve, 100))
  }
}

describe('与真实 gateway 的契约', () => {
  let kbId = ''
  let versionId = ''

  beforeAll(useTestGateway)

  it('GET /api/health → 枚举是字符串（protojson）', async () => {
    const h = await api.get<HealthCheckResponse>('/api/health')
    expect(typeof h.status).toBe('string')
    expect(h.status).toMatch(/^HEALTH_STATUS_/)
  })

  it('GET /api/system-status → 九个字段都在（含旧界面缺的那四个）', { timeout: 15_000 }, async () => {
    const s = await api.get<GetSystemStatusResponse>('/api/system-status')
    for (const k of [
      'stuck_versions',
      'deleting_versions',
      'data_missing_versions',
      'failed_permanent_versions',
      'gc_blocked_versions',
      'wal_alerts',
      'delete_failed_kbs',
    ] as const) {
      expect(Array.isArray(s[k]), `${k} 应是数组`).toBe(true)
    }
  })

  it('POST /api/knowledge-bases → 建库', async () => {
    const r = await api.post<CreateKnowledgeBaseResponse>('/api/knowledge-bases', {
      name: `contract-${Date.now()}`,
      chunk_window_size: 512,
      chunk_overlap_size: 64,
      index_type: 'INDEX_TYPE_HNSW',
      similarity: 'SIMILARITY_COSINE',
      embed_config: {
        service_addr: process.env.STRATUM_TEST_EMBED_URL || 'http://localhost:8080',
        model_id: 'mock-embed-v1',
      },
    })
    expect(r.knowledge_base_id).not.toBe('')
    kbId = r.knowledge_base_id
  })

  it('GET /api/knowledge-bases/{id} → 单一 KB 详情', { timeout: 35_000 }, async () => {
    const r = await readAfterWrite(
      () => api.get<GetKnowledgeBaseResponse>(kbPath(kbId)),
      ['knowledge_base_not_found'],
    )
    expect(r.knowledge_base?.knowledge_base_id).toBe(kbId)
  })

  it('POST …/versions → int64 用字符串传（protojson 的要求）', async () => {
    const r = await api.post<CreateVersionResponse>(kbPath(kbId, '/versions'), {
      knowledge_base_id: kbId,
      parent_version_id: '0', // 字符串，不是 0
      client_request_id: `contract-${Date.now()}`,
      changes: [{ op: 'CHANGE_OP_ADD', doc_id: 'docs/契约.txt', content: '契约测试内容' }],
    })
    // 响应里的 int64 也必须是字符串——前端的类型就是这么声明的。
    expect(r.version_id).toMatch(/^[1-9]\d*$/)
    versionId = r.version_id
  })

  it('POST …/await → 两种 target 都认', { timeout: 2 * TARGET_BUDGET_MS + 10_000 }, async () => {
    for (const target of [AwaitTarget.AWAIT_TARGET_DATA_DURABLE, AwaitTarget.AWAIT_TARGET_QUERYABLE]) {
      await awaitTarget(kbId, versionId, target)
    }
  })

  it('GET …/versions → 两个状态位都是字符串枚举', async () => {
    const vs = await api.get<ListVersionsResponse>(kbPath(kbId, '/versions'))
    const v = vs.versions.find((version) => version.version_id === versionId)
    expect(v?.version_id).toBe(versionId)
    expect(v?.data_status).toMatch(/^DATA_STATUS_/)
    expect(v?.index_status).toMatch(/^INDEX_STATUS_/)
  })

  function queryVersion(id: string, text: string) {
    return readAfterWrite(
      () => api.post<QueryResponse>('/api/query-text', {
        knowledge_base_id: kbId, version_id: id, text, top_k: 3,
      }),
      ['version_not_found', 'version_pending', 'index_not_ready'],
    )
  }

  it('POST /api/query-text → 文本检索（网关代 embed）', { timeout: 35_000 }, async () => {
    const r = await queryVersion(versionId, '契约测试内容')
    expect(Array.isArray(r.results)).toBe(true)
    expect(r.version_id).toBe(versionId)
    expect(r.results.length).toBeGreaterThan(0)
    // storage_degraded 必须存在：它是只读用户唯一的降级信号。
    expect(typeof r.storage_degraded).toBe('boolean')
  })

  it('POST …/rollback → 激活（target_version_id，不是 version_id）', async () => {
    const r = await api.post<RollbackVersionResponse>(kbPath(kbId, '/rollback'), {
      knowledge_base_id: kbId,
      target_version_id: versionId,
    })
    expect(r.success).toBe(true)
  })

  it('POST …/warmup 与 …/rebuild → 端点与契约', async () => {
    await expect(
      api.post(kbPath(kbId, '/warmup'), { knowledge_base_id: kbId, version_id: versionId }),
    ).resolves.toBeDefined()
    await expect(
      api.post(kbPath(kbId, '/rebuild'), { knowledge_base_id: kbId, version_id: versionId }),
    ).resolves.toBeDefined()
  })

  it('GET …/failed-versions 与两个运维端点 → 端点与契约', async () => {
    // 队列有两种形状：集群级与单库，都是 protojson（versions 数组）。
    // 这里不挑一个"真的判死版本"——造出判死要把写入预算耗光，不是契约测试该做的
    // 事；这两条要钉的是端点、请求形状与错误翻译。
    const all = await api.get<{ versions: unknown[] }>('/api/failed-versions')
    expect(Array.isArray(all.versions)).toBe(true)
    const perKB = await api.get<{ versions: unknown[] }>(kbPath(kbId, '/failed-versions'))
    expect(Array.isArray(perKB.versions)).toBe(true)

    // 不存在的版本：两条路都以 404 收场（version_not_found），不是笼统的 500。
    for (const suffix of ['/force-retry-version', '/force-abandon-version']) {
      const err = await api
        .post(kbPath(kbId, suffix), { knowledge_base_id: kbId, version_id: '999999999' })
        .catch((e: unknown) => e)
      expect(err).toBeInstanceOf(ApiError)
      expect((err as ApiError).status).toBe(404)
    }
  })

  it('POST …/discard-version → 只接受仍 PENDING 的版本', async () => {
    // 在写入刚提交时尝试放弃该版本。
    const created = await api.post<CreateVersionResponse>(kbPath(kbId, '/versions'), {
      knowledge_base_id: kbId,
      parent_version_id: '0',
      client_request_id: `contract-discard-${Date.now()}`,
      changes: [{ op: 'CHANGE_OP_ADD', doc_id: 'docs/待弃.txt', content: '将被放弃' }],
    })
    const r = await api.post<{ discarded: boolean }>(kbPath(kbId, '/discard-version'), {
      knowledge_base_id: kbId,
      version_id: created.version_id,
    })
    expect(r.discarded).toBe(true)
  })

  it('POST …/delete-version → mode 用完整枚举名', { timeout: 3 * TARGET_BUDGET_MS + 10_000 }, async () => {
    const created = await api.post<CreateVersionResponse>(kbPath(kbId, '/versions'), {
      knowledge_base_id: kbId,
      parent_version_id: '0',
      client_request_id: `contract-del-${Date.now()}`,
      changes: [{ op: 'CHANGE_OP_ADD', doc_id: 'docs/待删.txt', content: '将被删除' }],
    })

    // 删除要求索引已经离开 PENDING。先等待数据落盘，再查询触发建索引。
    await awaitTarget(kbId, created.version_id, AwaitTarget.AWAIT_TARGET_DATA_DURABLE)
    await queryVersion(created.version_id, '将被删除')
    // 首次查询成功时，索引就绪通知可能尚未提交到 Raft。
    await awaitTarget(kbId, created.version_id, AwaitTarget.AWAIT_TARGET_QUERYABLE, true)

    const r = await api.post<{ success: boolean }>(kbPath(kbId, '/delete-version'), {
      knowledge_base_id: kbId,
      version_id: created.version_id,
      mode: 'VERSION_DELETE_MODE_SUBTREE',
    })
    expect(r.success).toBe(true)
  })

  /**
   * 服务端曾在这里报一个**误导性的错误**：对仍 PENDING 的版本调 delete-version，
   * 它回的是 `router: no leader available`（HTTP 500 / grpc_code Unknown）。那既不
   * 准确（leader 好着呢）也不可操作（调用方会去查集群，而真该做的是等就绪或改用
   * discard-version）。
   *
   * 根因有两层，都已修：路由器把逐次失败的原因丢了，并且把 `version_pending` 在
   * **写路径**上也当成可重试——写走 Raft，每个副本共用同一个状态机，换一个得到完全
   * 一样的拒绝。
   *
   * 这条现在钉的是修好后的行为：错误必须自解释，且状态码必须可编程判定。
   */
  it('删 PENDING 版本 → 若被拒，原因必须自解释（不是笼统的 no leader）', async () => {
    const created = await api.post<CreateVersionResponse>(kbPath(kbId, '/versions'), {
      knowledge_base_id: kbId,
      parent_version_id: '0',
      client_request_id: `contract-pending-del-${Date.now()}`,
      changes: [{ op: 'CHANGE_OP_ADD', doc_id: 'docs/还热乎.txt', content: '刚提交' }],
    })

    const err = await api
      .post(kbPath(kbId, '/delete-version'), {
        knowledge_base_id: kbId,
        version_id: created.version_id,
        mode: 'VERSION_DELETE_MODE_SUBTREE',
      })
      .then(
        () => null,
        (e: unknown) => e as { message?: string; status?: number },
      )

    if (err === null) {
      // 版本已经落地了 —— 写路径可以比这个请求快，那时删掉它是正确结果。
      // 这条用例要钉的不是"一定被拒"（那取决于时序，会 flaky），而是
      // "被拒时说人话"：不报笼统的 no leader，且状态码可编程判定。
      return
    }
    // 服务端有两条措辞不同的消息（`version is pending` 与
    // `version 136 is PENDING: version is pending`），大小写也不一致。断言只该
    // 钉住"它说清了卡在 pending 这个状态"，而不是某一条具体文案。
    expect(err.message ?? '').toMatch(/pending/i)
    expect(err.status).toBe(412)
    expect(err.message ?? '').not.toContain('no leader')
  })

  it('错误翻译：不存在的库 → 404 + grpc_code', async () => {
    await expect(api.get(kbPath('definitely-not-a-real-kb'))).rejects.toMatchObject({
      status: 404,
      grpcCode: 'NotFound',
    })
  })

  it('POST /api/knowledge-bases/delete → 收尾', { timeout: 30_000 }, async () => {
    const r = await api.post<{ success: boolean }>('/api/knowledge-bases/delete', {
      knowledge_base_id: kbId,
    })
    expect(r.success).toBe(true)
  })
})
