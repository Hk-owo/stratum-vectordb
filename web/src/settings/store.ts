/**
 * 界面偏好的持久化：选中的知识库、检索参数、导入模式（浏览器 localStorage）。
 *
 * 读失败一律回退默认值：一份读不出来的偏好不该让界面起不来。
 */
export interface Prefs {
  /** 上次选中的知识库。空表示还没选过，界面据此显示占位。 */
  selected_kb_id: string | null
  top_k: number
  aggregation: string
  /**
   * 导入模式：true 表示按 AWAIT_TARGET_DATA_DURABLE 收口（多数派落盘即完成）。
   *
   * **默认 true**：客户端能确认的事实到数据为止。索引按需构建，
   * 没人查询就不建，所以"等索引 READY"在没有查询的情况下不会自己到来。
   */
  durable_only: boolean
}

export const DEFAULT_PREFS: Prefs = {
  selected_kb_id: null,
  top_k: 5,
  aggregation: 'AGGREGATION_METHOD_MEDIAN',
  durable_only: true,
}

const KEY = 'stratum:prefs'

export async function loadPrefs(): Promise<Prefs> {
  try {
    const raw = localStorage.getItem(KEY)
    if (raw === null) return { ...DEFAULT_PREFS }
    // 容忍缺失或多余的字段，避免旧格式导致整份偏好失效。
    return { ...DEFAULT_PREFS, ...(JSON.parse(raw) as Partial<Prefs>) }
  } catch {
    return { ...DEFAULT_PREFS }
  }
}

/**
 * 合并写入。只传变化的字段，调用方不必先读一遍 —— 也避免两个页面各自持有一份
 * 陈旧快照时互相覆盖。
 */
export async function savePrefs(patch: Partial<Prefs>): Promise<void> {
  const next = { ...(await loadPrefs()), ...patch }

  try {
    localStorage.setItem(KEY, JSON.stringify(next))
  } catch {
    // 配额满或隐私模式下写不进去。只影响下次打开时的默认值，不拦当前操作。
  }
}
