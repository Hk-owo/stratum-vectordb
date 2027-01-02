/**
 * 「等就绪」的判定：把一次 AwaitVersion 的回答加上"我手里还有没有 changes"，
 * 翻译成调用方的下一个动作。
 *
 * 这是 client/pending.go 里 `Decide` 的浏览器版——那份 Go 实现的注释把理由
 * 说得比这里更完整，核心是：**服务端只报告事实，选择由调用方做**。
 * 集群能证明"没有任何可达副本持有这份数据"（data_missing），但"这份 changes
 * 是否还存在于世上"只有调用方知道。所以服务端给 fact，调用方给决定
 * （docs/client-integration-guide.md §7、docs/await-version-plan.md §4.3）。
 */
import type { AwaitVersionResponse } from '../api/gen/knowledgebase'

export type Decision =
  /** 按服务端给的建议间隔再问一次。 */
  | 'WAIT'
  /** 写入已落地。 */
  | 'DONE'
  /** 用**同一个**幂等键重发同一批 changes。 */
  | 'RESEND'
  /** 这个版本永远不会落地，而 changes 也找不回来了。 */
  | 'DISCARD'

/**
 * AwaitVersion 会报的 stage。与服务端 service.Stage* 逐字对应——Go 侧那份用
 * 测试钉住了这个对应关系，这里同样不引用服务端代码（前端也引不到），
 * 所以改动时两边都要看。
 */
export const STAGES = {
  dataPending: 'DATA_PENDING',
  dataDurable: 'DATA_DURABLE',
  dataFailedPermanent: 'DATA_FAILED_PERMANENT',
  deleting: 'DELETING',
} as const

export type AwaitTargetKind = 'DATA_DURABLE'

function isTargetReached(stage: string, _target: AwaitTargetKind): boolean {
  return stage === STAGES.dataDurable
}

export function decide(
  resp: AwaitVersionResponse,
  haveChanges: boolean,
  target: AwaitTargetKind = 'DATA_DURABLE',
): Decision {
  if (isTargetReached(resp.stage, target)) {
    return 'DONE'
  }

  switch (resp.stage) {
    case STAGES.dataFailedPermanent:
      return haveChanges ? 'RESEND' : 'DISCARD'

    case STAGES.deleting:
      return 'DISCARD'

    case STAGES.dataPending:
      if (resp.data_missing) {
        return haveChanges ? 'RESEND' : 'DISCARD'
      }
      return 'WAIT'

    default:
      return 'WAIT'
  }
}

/** 判定是否已经到了终局（不必再轮询）。 */
export function isTerminal(d: Decision): boolean {
  return d !== 'WAIT'
}
