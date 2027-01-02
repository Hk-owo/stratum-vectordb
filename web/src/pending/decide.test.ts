import { readFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'

import type { AwaitVersionResponse } from '../api/gen/knowledgebase'
import { decide, STAGES, type Decision } from './decide'

/** 只填判定用得到的两个字段，其余给安全的零值。 */
function resp(stage: string, dataMissing = false): AwaitVersionResponse {
  return {
    version: undefined,
    stage,
    retry_after_ms: '0',
    data_missing: dataMissing,
  }
}

describe('decide', () => {
  // 与 client/pending_test.go 的 TestDecide_EveryStageAndBothOwnershipStates 逐条对应：
  // 每个 stage × 「changes 还在不在手里」的两种状态。Go 侧那份是权威实现，
  // 这里多一条都不能少——漏一条就等于放过一种"数据救不回来"的路径。
  const cases: Array<{
    name: string
    stage: string
    dataMissing: boolean
    haveChanges: boolean
    want: Decision
  }> = [
    { name: '还在写：等', stage: STAGES.dataPending, dataMissing: false, haveChanges: true, want: 'WAIT' },
    { name: '数据已持久即完成', stage: STAGES.dataDurable, dataMissing: false, haveChanges: true, want: 'DONE' },
    { name: '数据已持久且没有 changes 也是完成', stage: STAGES.dataDurable, dataMissing: false, haveChanges: false, want: 'DONE' },
    { name: '正在删除：放弃', stage: STAGES.deleting, dataMissing: false, haveChanges: true, want: 'DISCARD' },
    { name: '数据缺失但 changes 还在：重发', stage: STAGES.dataPending, dataMissing: true, haveChanges: true, want: 'RESEND' },
    { name: '数据缺失且 changes 已丢：只能放弃', stage: STAGES.dataPending, dataMissing: true, haveChanges: false, want: 'DISCARD' },
    { name: '数据侧判死、changes 还在：从头来', stage: STAGES.dataFailedPermanent, dataMissing: false, haveChanges: true, want: 'RESEND' },
    { name: '数据侧判死、changes 已丢：放弃', stage: STAGES.dataFailedPermanent, dataMissing: false, haveChanges: false, want: 'DISCARD' },
    { name: '陌生 stage 是更新版服务端：什么都不能毁', stage: 'SOMETHING_NEW', dataMissing: false, haveChanges: true, want: 'WAIT' },
  ]

  it.each(cases)('$name', ({ stage, dataMissing, haveChanges, want }) => {
    expect(decide(resp(stage, dataMissing), haveChanges)).toBe(want)
  })

  it('data_missing 只对 DATA_PENDING 有影响（其余 stage 上它不改变判定）', () => {
    for (const stage of [STAGES.dataDurable, STAGES.dataFailedPermanent, STAGES.deleting]) {
      expect(decide(resp(stage, true), true)).toBe(decide(resp(stage, false), true))
    }
  })

  it('默认目标是 DATA_DURABLE：数据落盘就算完成', () => {
    expect(decide(resp(STAGES.dataDurable), true)).toBe('DONE')
    expect(decide(resp(STAGES.dataPending), true)).toBe('WAIT')
  })
})

describe('decide 的目标维度（await target）', () => {
  it('DATA_DURABLE 目标：DURABLE 就算完成', () => {
    expect(decide(resp(STAGES.dataDurable), true, 'DATA_DURABLE')).toBe('DONE')
  })

  it('DATA_DURABLE 目标：还没到 DURABLE 就继续等', () => {
    expect(decide(resp(STAGES.dataPending), true, 'DATA_DURABLE')).toBe('WAIT')
  })

  it('终局判定不被目标检查吞掉', () => {
    expect(decide(resp(STAGES.dataFailedPermanent), true, 'DATA_DURABLE')).toBe('RESEND')
    expect(decide(resp(STAGES.dataFailedPermanent), false, 'DATA_DURABLE')).toBe('DISCARD')
    expect(decide(resp(STAGES.deleting), true, 'DATA_DURABLE')).toBe('DISCARD')
  })

  it('data_missing 触发重发/放弃', () => {
    expect(decide(resp(STAGES.dataPending, true), true, 'DATA_DURABLE')).toBe('RESEND')
    expect(decide(resp(STAGES.dataPending, true), false, 'DATA_DURABLE')).toBe('DISCARD')
  })
})

describe('STAGES 与服务端常量一致', () => {
  const goSource = readFileSync(
    new URL('../../../service/await_version.go', import.meta.url),
    'utf8',
  )

  const pairs: Array<[string, keyof typeof STAGES]> = [
    ['StageDataPending', 'dataPending'],
    ['StageDataDurable', 'dataDurable'],
    ['StageDataFailedPermanent', 'dataFailedPermanent'],
    ['StageDeleting', 'deleting'],
  ]

  it.each(pairs)('%s 一致', (goConst, ourKey) => {
    const m = new RegExp(`${goConst}\\s*=\\s*"([^"]+)"`).exec(goSource)
    expect(m, `service/await_version.go 里找不到 ${goConst}`).not.toBeNull()
    expect(STAGES[ourKey]).toBe(m?.[1])
  })
})
