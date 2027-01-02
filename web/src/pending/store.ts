/**
 * 在途批次的本机记录 —— `client/pending.go` 里 `Store` 的浏览器侧等价物。
 *
 * 为什么必须有它：**集群不替任何人保存 changes**。本进程之外的唯一副本要等协调者写下
 * WAL BEGIN 才出现，所以在那之前的每一次提交，只有调用方手里有这份数据。
 *
 * 浏览器侧持久化在 IndexedDB（与 history 共用 `../idb.ts` 中的数据库）。
 */
import type { ChangeOp } from '../api/gen/knowledgebase'
import { PENDING_STORE, run } from '../idb'

/** 一条文档变更，与线上 DocChange 同形。 */
export interface Change {
  op: ChangeOp
  doc_id: string
  /** ADD / UPDATE 必填：整篇全文（服务端没有"只传片段"的路径）。 */
  content?: string
}

export interface PendingWrite {
  /** 本地主键，同时用作 `client_request_id`。 */
  id: string
  knowledge_base_id: string
  /** 分配到的版本号。protojson 的 int64 是字符串，这里照存。 */
  version_id: string
  client_request_id: string
  changes: Change[]
  /** ISO 8601。 */
  submitted_at: string
  /** 已经到达终局（DONE/DISCARD）的批次不再需要重发。 */
  settled: boolean
}

/** 全部在途批次，按提交时间升序（老的在前，重连时先补它们）。 */
export async function loadPending(): Promise<PendingWrite[]> {
  const all = await run<PendingWrite[]>(
    PENDING_STORE,
    'readonly',
    (s) => s.getAll() as IDBRequest<PendingWrite[]>,
  )
  return all.sort((a, b) => a.submitted_at.localeCompare(b.submitted_at))
}

/** 只取还没到终局的——刷新后要接着等/重发的就是这批。 */
export async function loadUnsettled(): Promise<PendingWrite[]> {
  return (await loadPending()).filter((w) => !w.settled)
}

/**
 * 未到局批次的**进程内镜像**。
 *
 * 为什么需要它：`beforeunload` 不允许 await，而"这次退出要不要拦"必须当场回答。
 * 直接从 IndexedDB 读是异步的，来不及；所以判据走这份缓存，启动时与每次写记录后同步维护。
 */
let unsettledCache: PendingWrite[] = []

/** 读一遍本机记录，返回未到局的那批，并把它作为新的缓存。 */
export async function refreshUnsettled(): Promise<PendingWrite[]> {
  const rows = await loadUnsettled()
  unsettledCache = rows
  return rows
}

/** 缓存的未到局批次（同步）。退出判据用它。 */
export function cachedUnsettled(): readonly PendingWrite[] {
  return unsettledCache
}

function cachePut(w: PendingWrite): void {
  const rest = unsettledCache.filter((x) => x.id !== w.id)
  unsettledCache = w.settled
    ? rest
    : [...rest, w].sort((a, b) => a.submitted_at.localeCompare(b.submitted_at))
}

function cacheDelete(id: string): void {
  unsettledCache = unsettledCache.filter((x) => x.id !== id)
}

export async function getPending(id: string): Promise<PendingWrite | undefined> {
  return run<PendingWrite | undefined>(
    PENDING_STORE,
    'readonly',
    (s) => s.get(id) as IDBRequest<PendingWrite | undefined>,
  )
}

/**
 * 写入或覆盖。必须在**发出 CreateVersion 之前**调用——先记再发，顺序反了就等于没记。
 */
export async function upsertPending(w: PendingWrite): Promise<void> {
  await run<IDBValidKey>(PENDING_STORE, 'readwrite', (s) => s.put(w))
  // 落盘成功之后才更新镜像：反过来的话，写失败会让缓存声称"记下了"。
  cachePut(w)
}

export async function removePending(id: string): Promise<void> {
  await run<undefined>(
    PENDING_STORE,
    'readwrite',
    (s) => s.delete(id) as IDBRequest<undefined>,
  )
  cacheDelete(id)
}

/**
 * 幂等键。时间在前，便于人在日志里排序；随机后缀，避免同毫秒的两个标签页撞键。
 *
 * 撞键不是小事：同一个 key 会**复用**首次分配的版本，两个不同的批次撞上就会
 * 互相顶掉对方的版本。
 */
export function newRequestId(): string {
  const suffix = new Uint8Array(4)
  crypto.getRandomValues(suffix)
  const hex = Array.from(suffix, (b) => b.toString(16).padStart(2, '0')).join('')
  return `web-${Date.now()}-${hex}`
}
