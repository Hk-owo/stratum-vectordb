// 运维契约只读，不改配置或启停服务。
import { beforeAll, describe, expect, it } from 'vitest'

import { ApiError, api } from './client'
import { useTestGateway } from './testGateway'
import {
  SERVICES,
  type NodeStatus,
  type NodesResponse,
  type OpsConfig,
  type ServiceLogs,
} from './ops'

describe('与真实 gateway 的 /ops 契约', () => {
  beforeAll(useTestGateway)

  it('GET /ops/health → 只有 status 与 node_id', async () => {
    const h = await api.get<{ status: string; node_id: number }>('/ops/health')
    expect(h.status).toBe('ok')
    expect(typeof h.node_id).toBe('number')
  })

  it('GET /ops/status → 三个服务都在，字段名与类型对得上', async () => {
    const st = await api.get<NodeStatus>('/ops/status')
    expect(typeof st.node_id).toBe('number')
    expect(st.services.map((s) => s.service).sort()).toEqual([...SERVICES].sort())
    for (const s of st.services) {
      expect(typeof s.running, `${s.service}.running`).toBe('boolean')
      expect(typeof s.log_file, `${s.service}.log_file`).toBe('string')
      // 未运行时不该有 pid：Go 侧是 omitempty，这里顺带钉住它不是 0 或 null。
      if (!s.running) expect(s.pid).toBeUndefined()
    }
  })

  it('GET /ops/nodes → 本机节点被标出来，且带着自己的服务状态', async () => {
    const n = await api.get<NodesResponse>('/ops/nodes')
    const local = n.nodes.find((x) => x.id === n.local_node_id)
    expect(local, 'cluster 配置里必须有本机节点').toBeDefined()
    expect(local?.local).toBe(true)
    expect(local?.online).toBe(true)
    expect(local?.services ?? []).toHaveLength(SERVICES.length)
  })

  it('GET /ops/config → 手抄的 OpsConfig 与网关输出一致', async () => {
    // 这份类型没有 .proto 可生成，字段名写错只会表现为 undefined。所以抽查
    // 每一个"页面上真的会读"的字段。
    const c = await api.get<OpsConfig>('/ops/config')
    expect(typeof c.node_id).toBe('number')
    expect(typeof c.bin_dir).toBe('string')
    expect(typeof c.log_dir).toBe('string')
    expect(typeof c.config_dir).toBe('string')
    expect(Array.isArray(c.cluster)).toBe(true)
    expect(typeof c.docker.enabled).toBe('boolean')
    expect(typeof c.services.vecstore.grpc_addr).toBe('string')
    expect(typeof c.services.vecstore.rocksdb_path).toBe('string')
    expect(typeof c.services.embed.service_addr).toBe('string')
    expect(typeof c.services.stratum.raft_addr).toBe('string')
    expect(Array.isArray(c.services.stratum.peers)).toBe(true)
  })

  it('GET /ops/logs/{service} → lines 是行数组（不是一整段文本）', async () => {
    const logs = await api.get<ServiceLogs>('/ops/logs/stratum?lines=5')
    expect(logs.service).toBe('stratum')
    expect(Array.isArray(logs.lines)).toBe(true)
    expect(typeof logs.truncated).toBe('boolean')
    expect(typeof logs.log_file).toBe('string')
  })

  it('未知服务名 → 400，且错误体是 {"error": …}（运维面没有 grpc_code）', async () => {
    const err = await api.get('/ops/logs/nope').catch((e: unknown) => e)
    expect(err).toBeInstanceOf(ApiError)
    const e = err as ApiError
    expect(e.status).toBe(400)
    // message 是网关写的那句文本，而不是 client.ts 的兜底 "HTTP 400"——
    // 兜底值意味着错误体不是我们以为的那个形状。
    expect(e.message).toContain('nope')
    expect(e.grpcCode).toBe('Unknown')
  })
})
