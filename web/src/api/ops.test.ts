import { describe, expect, it } from 'vitest'

import {
  containerHealthBadge,
  containerStatusBadge,
  dockerGroups,
  nodeOpsPath,
  serviceBadge,
  type DockerNode,
  type DockerStatus,
  type ServiceStatus,
} from './ops'

describe('nodeOpsPath', () => {
  it('本机走直连，不带 /nodes/{id}', () => {
    expect(nodeOpsPath(1, 1, '/status')).toBe('/ops/status')
    expect(nodeOpsPath(1, 1, '/config')).toBe('/ops/config')
    expect(nodeOpsPath(1, 1, '/logs/stratum?lines=200')).toBe('/ops/logs/stratum?lines=200')
  })

  it('远端节点走网关转发', () => {
    expect(nodeOpsPath(2, 1, '/status')).toBe('/ops/nodes/2/status')
    expect(nodeOpsPath(7, 1, '/start')).toBe('/ops/nodes/7/start')
  })

  it('还不知道本机 id 时按远端拼——那对任何 id 都是合法请求', () => {
    // 反过来的错判（把远端当本机）会真的把请求发到错误的机器上；这个方向的
    // 错判只是多一跳转发，网关自己会分发回本地。
    expect(nodeOpsPath(1, null, '/status')).toBe('/ops/nodes/1/status')
  })

  it('可以不接尾巴', () => {
    expect(nodeOpsPath(3, 1)).toBe('/ops/nodes/3')
  })
})

function svc(over: Partial<ServiceStatus> = {}): ServiceStatus {
  return { service: 'vecstore', running: false, log_file: 'run/log/vecstore.log', ...over }
}

describe('serviceBadge', () => {
  it('运行中 → ok', () => {
    expect(serviceBadge(svc({ running: true, pid: 42 }))).toEqual({ label: '运行中', tone: 'ok' })
  })

  it('从没起过 → 中性的"未运行"', () => {
    expect(serviceBadge(svc())).toEqual({ label: '未运行', tone: '' })
  })

  it('起过又退出 → 必须与"没起过"区分开，并带出原因', () => {
    // 两者在 wire 上都是 running:false，唯一的区别是 last_error。显示成同一个
    // 样子会让人以为进程是自己停的，从而不去看日志——这正是这条断言的意义。
    const b = serviceBadge(svc({ last_error: 'process exited' }))
    expect(b.tone).toBe('bad')
    expect(b.label).toContain('process exited')
  })
})

describe('容器徽章', () => {
  it('running / healthy 是 ok', () => {
    expect(containerStatusBadge('running')).toEqual({ label: '运行中', tone: 'ok' })
    expect(containerHealthBadge('healthy')).toEqual({ label: '健康', tone: 'ok' })
  })

  it('absent 是"不存在"，不是错误色', () => {
    expect(containerStatusBadge('absent')).toEqual({ label: '不存在', tone: '' })
  })

  it('没有 healthcheck 的容器显示"无检查"', () => {
    expect(containerHealthBadge('none')).toEqual({ label: '无检查', tone: '' })
    expect(containerHealthBadge('-')).toEqual({ label: '—', tone: '' })
  })

  it('未知取值原样显示，不吞成空白', () => {
    // docker 的 State 值会随版本增加；静默显示空白比显示一个陌生词更糟。
    expect(containerStatusBadge('whatever')).toEqual({ label: 'whatever', tone: '' })
  })
})

function node(over: Partial<DockerNode> = {}): DockerNode {
  return { id: 1, name: 'stratum-node1', status: 'running', health: 'healthy', grpc_port: 17000, leader: false, ...over }
}

function dockerStatus(over: Partial<DockerStatus> = {}): DockerStatus {
  return { network: 'stratum-net', count: 1, base_port: 17000, image: 'img', nodes: [node()], ...over }
}

describe('dockerGroups', () => {
  it('单层拓扑只有一组，且不加标题', () => {
    const groups = dockerGroups(dockerStatus({ nodes: [node({ id: 1 }), node({ id: 2 })] }))
    expect(groups).toHaveLength(1)
    expect(groups[0]?.title).toBeNull()
    expect(groups[0]?.nodes).toHaveLength(2)
  })

  it('两层拓扑按层分组——两组不可互换，也不能排成一张表', () => {
    const st = dockerStatus({
      topology: 'two-tier',
      count: 3,
      control_count: 2,
      storage_count: 1,
      nodes: [
        node({ id: 1, tier: 'control', name: 'stratum-control1' }),
        node({ id: 2, tier: 'control', name: 'stratum-control2' }),
        node({ id: 3, tier: 'storage', name: 'stratum-storage1' }),
      ],
    })

    const groups = dockerGroups(st)
    expect(groups.map((g) => g.tier)).toEqual(['control', 'storage'])
    expect(groups[0]?.nodes.map((n) => n.id)).toEqual([1, 2])
    expect(groups[1]?.nodes.map((n) => n.id)).toEqual([3])
    // 不丢节点：分组只是展示，任何节点都必须出现在某一组里。
    expect(groups.flatMap((g) => g.nodes)).toHaveLength(st.nodes.length)
  })

  it('没有 tier 的节点也不会凭空消失', () => {
    const st = dockerStatus({ topology: 'two-tier', nodes: [node({ id: 1, tier: 'control' }), node({ id: 2 })] })
    expect(dockerGroups(st).flatMap((g) => g.nodes).map((n) => n.id)).toEqual([1])
  })
})
