/**
 * 偏好持久化（localStorage）单元测试。
 */
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { DEFAULT_PREFS, loadPrefs, savePrefs } from './store'

/** 最小可用的 localStorage 替身。 */
function installStorage(seed: Record<string, string> = {}): Map<string, string> {
  const m = new Map(Object.entries(seed))
  vi.stubGlobal('localStorage', {
    getItem: (k: string) => m.get(k) ?? null,
    setItem: (k: string, v: string) => void m.set(k, v),
    removeItem: (k: string) => void m.delete(k),
    clear: () => m.clear(),
  })
  return m
}

/** 让 setItem 抛错，模拟配额满或隐私模式。 */
function installFailingStorage(): void {
  vi.stubGlobal('localStorage', {
    getItem: () => null,
    setItem: () => {
      throw new DOMException('QuotaExceededError')
    },
    removeItem: () => undefined,
    clear: () => undefined,
  })
}

describe('偏好持久化（浏览器路径）', () => {
  beforeEach(() => {
    vi.unstubAllGlobals()
  })

  it('没有记录时回退默认值', async () => {
    installStorage()
    expect(await loadPrefs()).toEqual(DEFAULT_PREFS)
  })

  it('写进去再读出来是同一份', async () => {
    installStorage()
    await savePrefs({ selected_kb_id: 'kb-7', top_k: 12 })
    const p = await loadPrefs()
    expect(p.selected_kb_id).toBe('kb-7')
    expect(p.top_k).toBe(12)
    expect(p.aggregation).toBe(DEFAULT_PREFS.aggregation)
    expect(p.durable_only).toBe(DEFAULT_PREFS.durable_only)
  })

  it('多次保存是合并，不是覆盖', async () => {
    installStorage()
    await savePrefs({ selected_kb_id: 'kb-1' })
    await savePrefs({ durable_only: true })
    const p = await loadPrefs()
    expect(p.selected_kb_id).toBe('kb-1')
    expect(p.durable_only).toBe(true)
  })

  it('文件被写坏时回退默认值，而不是抛出去', async () => {
    installStorage({ 'stratum:prefs': '{ 这不是 JSON' })
    expect(await loadPrefs()).toEqual(DEFAULT_PREFS)
  })

  it('缺字段的旧记录用默认值补齐', async () => {
    installStorage({ 'stratum:prefs': JSON.stringify({ top_k: 9 }) })
    const p = await loadPrefs()
    expect(p.top_k).toBe(9)
    expect(p.selected_kb_id).toBe(DEFAULT_PREFS.selected_kb_id)
    expect(p.aggregation).toBe(DEFAULT_PREFS.aggregation)
  })

  it('写不进去时不抛错（配额满 / 隐私模式）', async () => {
    installFailingStorage()
    await expect(savePrefs({ top_k: 3 })).resolves.toBeUndefined()
  })
})
