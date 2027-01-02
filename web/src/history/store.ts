/**
 * 本机操作历史：提交、重发、激活、放弃、删除、检索。
 *
 * 存储在浏览器 IndexedDB（与 pending-writes 共用 `../idb.ts` 中的数据库）。
 * 刻意不放 localStorage：IndexedDB 配额更大、异步不阻塞主线程。
 *
 * 记录里**不放检索结果**。历史要回答的是「我做过什么」，不是「当时返回了什么」。
 */
import { HISTORY_STORE, run } from '../idb'

export type HistoryKind = 'submit' | 'resend' | 'activate' | 'discard' | 'delete' | 'query'

export interface HistoryEntry {
  /** ISO 8601。 */
  at: string
  kind: HistoryKind
  knowledge_base_id: string
  /** 人读的一行说明。**要短**：它是这条记录体积的全部变量。 */
  detail: string
}

/** 界面一次展示多少条。 */
export const HISTORY_LIMIT = 200

/** `detail` 的上限。中文按 UTF-8 三字节算，200 字约 600 字节，一条记录约 0.7 KB。 */
export const DETAIL_MAX = 200

/** 导出是为了可测：截断是这里唯一有分支的纯逻辑。 */
export function clipDetail(s: string): string {
  const t = s.trim().replace(/\s+/g, ' ')
  return t.length <= DETAIL_MAX ? t : `${t.slice(0, DETAIL_MAX - 1)}…`
}

export function nowISO(): string {
  return new Date().toISOString()
}

/**
 * 追加一条。**best-effort**：记录失败不该让被记录的操作失败。
 */
export async function appendHistory(
  e: Omit<HistoryEntry, 'at' | 'detail'> & { at?: string; detail: string },
): Promise<void> {
  const entry: HistoryEntry = {
    at: e.at ?? nowISO(),
    kind: e.kind,
    knowledge_base_id: e.knowledge_base_id,
    detail: clipDetail(e.detail),
  }

  try {
    await run<IDBValidKey>(HISTORY_STORE, 'readwrite', (s) => s.add(entry))
  } catch {
    // 隐私模式 / 配额满：不拦操作。
  }
}

/**
 * 读最近 `limit` 条，**新的在前**。
 */
export async function loadHistory(limit: number = HISTORY_LIMIT): Promise<HistoryEntry[]> {
  try {
    const all = await run<HistoryEntry[]>(HISTORY_STORE, 'readonly', (s) =>
      s.getAll() as IDBRequest<HistoryEntry[]>,
    )
    // 自增键保证插入顺序，倒序即"新的在前"。
    return all.slice(-limit).reverse()
  } catch {
    return []
  }
}
