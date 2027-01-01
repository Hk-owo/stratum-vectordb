/**
 * 日志结构化解析与事件提取引擎（第一层观测能力）。
 *
 * Stratum 核心节点与 router 均使用 zap.NewProductionConfig()，输出标准 JSON 行；
 * vecstore / embed / gateway 运维输出可能是普通文本行。这里统一解析为 ParsedLogEntry，
 * 并从中提取：
 *   1. 按时间分桶的日志级别分布（WARN/ERROR 波形）
 *   2. Raft 共识选主 / 切主 / 快照事件时间线
 *   3. 索引构建方式（增量复用 vs 全量重建）、暴力扫描降级、LRU 告警与死向量 GC 统计
 *   4. 副本同步（Backfill / Peer Artifact / Reclaim / Deletion Sweep）事件
 *   5. 检索与写入阶段耗时拆解（Debug 级别 query: stage timings / service: create version timings）
 */

export type LogLevel = 'debug' | 'info' | 'warn' | 'error' | 'unknown'

export interface ParsedLogEntry {
  id: string
  source: string
  raw: string
  isJson: boolean
  /** Unix 毫秒时间戳；无法解析时为 null。 */
  tsMs: number | null
  level: LogLevel
  caller?: string
  msg: string
  fields: Record<string, unknown>
}

export interface LevelBucket {
  bucketMs: number
  endMs: number
  label: string
  debug: number
  info: number
  warn: number
  error: number
  unknown: number
  total: number
}

export type InsightCategory = 'raft' | 'index' | 'sync' | 'gc' | 'wal'

export interface InsightEvent {
  id: string
  tsMs: number | null
  source: string
  category: InsightCategory
  severity: 'info' | 'warn' | 'bad'
  title: string
  summary: string
  kbId?: string
  versionId?: string
  nodeId?: string
  term?: number
  rawEntry: ParsedLogEntry
}

export interface QueryTimingSample {
  id: string
  tsMs: number | null
  source: string
  kbId: string
  topK: number
  candidates: number
  matchedDocs: number
  vcmHit: string
  totalUs: number
  stages: {
    active: number
    meta: number
    bloom: number
    search: number
    filter: number
    agg: number
    read: number
    other: number
  }
}

export interface WriteTimingSample {
  id: string
  tsMs: number | null
  source: string
  kbId: string
  versionId: string
  changes: number
  totalUs: number
  stages: {
    gate: number
    convert: number
    execute: number
    other: number
  }
}

export interface IndexActivitySummary {
  appendReuse: number
  fromScratch: number
  fullRebuild: number
  failed: number
  bruteForceFallbacks: number
  lruOverCapacity: number
  gcCollected: number
  gcSkipped: number
}

export interface LogInsights {
  entries: ParsedLogEntry[]
  levelCounts: Record<LogLevel, number>
  buckets: LevelBucket[]
  events: InsightEvent[]
  raftEvents: InsightEvent[]
  indexSummary: IndexActivitySummary
  queryTimings: QueryTimingSample[]
  writeTimings: WriteTimingSample[]
}

const RESERVED_ZAP_KEYS = new Set(['level', 'ts', 'caller', 'msg', 'stacktrace', 'logger'])

function normalizeLevel(raw: unknown): LogLevel {
  if (typeof raw !== 'string') return 'unknown'
  switch (raw.toLowerCase()) {
    case 'debug':
      return 'debug'
    case 'info':
      return 'info'
    case 'warn':
    case 'warning':
      return 'warn'
    case 'error':
    case 'dpanic':
    case 'panic':
    case 'fatal':
      return 'error'
    default:
      return 'unknown'
  }
}

// ECMAScript Date 有效时间范围：±8.64e15 ms；同时限定在合理正时间戳内（1970-01-01 ~ 9999-12-31），
// 防止 5e19 这类异常数值突破安全整数精度导致分桶死循环。
const MAX_VALID_TS_MS = 253_402_300_799_999 // 9999-12-31T23:59:59.999Z

function parseTimestampMs(raw: unknown): number | null {
  if (typeof raw === 'number' && Number.isFinite(raw)) {
    // zap NewProduction 默认输出秒级浮点数（如 1735732800.123）；> 1e12 视为毫秒
    let ms: number | null = null
    if (raw > 1e12) {
      ms = Math.round(raw)
    } else if (raw > 1e9) {
      ms = Math.round(raw * 1000)
    }
    if (ms !== null && Number.isSafeInteger(ms) && ms >= 0 && ms <= MAX_VALID_TS_MS) {
      return ms
    }
    return null
  }
  if (typeof raw === 'string' && raw.trim() !== '') {
    const parsed = Date.parse(raw)
    if (Number.isFinite(parsed) && parsed >= 0 && parsed <= MAX_VALID_TS_MS) return parsed
  }
  return null
}

function inferPlainLevel(line: string): LogLevel {
  const upper = line.toUpperCase()
  if (/\b(FATAL|PANIC|ERROR|ERR)\b/.test(upper)) return 'error'
  if (/\b(WARN|WARNING)\b/.test(upper)) return 'warn'
  if (/\bDEBUG\b/.test(upper)) return 'debug'
  if (/\bINFO\b/.test(upper)) return 'info'
  return 'unknown'
}

const GO_LOG_TS_RE = /^(\d{4}\/\d{2}\/\d{2}\s+\d{2}:\d{2}:\d{2})\s+(.*)$/
const ISO_TS_RE = /^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)\s+(.*)$/

function parsePlainLine(line: string, source: string, idx: number): ParsedLogEntry {
  let tsMs: number | null = null
  let msg = line

  const goMatch = GO_LOG_TS_RE.exec(line)
  if (goMatch !== null) {
    const ts = Date.parse(goMatch[1].replace(/\//g, '-'))
    if (Number.isFinite(ts)) tsMs = ts
    msg = goMatch[2]
  } else {
    const isoMatch = ISO_TS_RE.exec(line)
    if (isoMatch !== null) {
      const ts = Date.parse(isoMatch[1])
      if (Number.isFinite(ts)) tsMs = ts
      msg = isoMatch[2]
    }
  }

  return {
    id: `${source}#${idx}`,
    source,
    raw: line,
    isJson: false,
    tsMs,
    level: inferPlainLevel(line),
    msg,
    fields: {},
  }
}

export function parseLogLine(line: string, source = 'local', idx = 0): ParsedLogEntry {
  const trimmed = line.trim()
  if (trimmed.startsWith('{') && trimmed.endsWith('}')) {
    try {
      const obj = JSON.parse(trimmed) as Record<string, unknown>
      if (typeof obj === 'object' && obj !== null && !Array.isArray(obj)) {
        const fields: Record<string, unknown> = {}
        for (const [k, v] of Object.entries(obj)) {
          if (!RESERVED_ZAP_KEYS.has(k)) {
            fields[k] = v
          }
        }
        const msg =
          typeof obj.msg === 'string'
            ? obj.msg
            : typeof obj.message === 'string'
              ? obj.message
              : trimmed
        return {
          id: `${source}#${idx}`,
          source,
          raw: line,
          isJson: true,
          tsMs: parseTimestampMs(obj.ts ?? obj.time ?? obj.timestamp),
          level: normalizeLevel(obj.level),
          caller: typeof obj.caller === 'string' ? obj.caller : undefined,
          msg,
          fields,
        }
      }
    } catch {
      // 回退到普通文本行解析
    }
  }
  return parsePlainLine(line, source, idx)
}

export function parseLogLines(lines: readonly string[], source = 'local'): ParsedLogEntry[] {
  const out: ParsedLogEntry[] = []
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]
    if (line.trim() === '') continue
    out.push(parseLogLine(line, source, i))
  }
  return out
}

function asString(v: unknown): string | undefined {
  if (typeof v === 'string' && v !== '') return v
  if (typeof v === 'number' && Number.isFinite(v)) return String(v)
  return undefined
}

function asNumber(v: unknown): number {
  if (typeof v === 'number' && Number.isFinite(v)) return v
  if (typeof v === 'string' && v.trim() !== '') {
    const n = Number(v)
    if (Number.isFinite(n)) return n
  }
  return 0
}

function formatBucketLabel(ms: number, spanMs: number): string {
  const d = new Date(ms)
  const hh = String(d.getHours()).padStart(2, '0')
  const mm = String(d.getMinutes()).padStart(2, '0')
  const ss = String(d.getSeconds()).padStart(2, '0')
  if (spanMs >= 24 * 3_600_000) {
    const mo = String(d.getMonth() + 1).padStart(2, '0')
    const day = String(d.getDate()).padStart(2, '0')
    return `${mo}-${day} ${hh}:${mm}`
  }
  return spanMs <= 10 * 60_000 ? `${hh}:${mm}:${ss}` : `${hh}:${mm}`
}

function alignedBucketCount(minMs: number, maxMs: number, stepMs: number): number {
  return Math.floor(maxMs / stepMs) - Math.floor(minMs / stepMs) + 1
}

function buildBuckets(entries: readonly ParsedLogEntry[], maxBuckets = 24): LevelBucket[] {
  const dated = entries.filter((e): e is ParsedLogEntry & { tsMs: number } => e.tsMs !== null)
  if (dated.length === 0) return []

  let minMs = dated[0].tsMs
  let maxMs = dated[0].tsMs
  for (const e of dated) {
    if (e.tsMs < minMs) minMs = e.tsMs
    if (e.tsMs > maxMs) maxMs = e.tsMs
  }

  const safeMax = Math.max(2, maxBuckets)
  const spanMs = Math.max(maxMs - minMs, 1000)
  // 选择整齐的时间桶步长；若所有预设步长仍超过 safeMax（例如异常时钟跨度），
  // 继续增大步长直到对齐后的实际桶数 <= safeMax，既不截断日志也不溢出。
  const candidates = [
    5_000,
    15_000,
    30_000,
    60_000,
    300_000,
    900_000,
    3_600_000,
    6 * 3_600_000,
    24 * 3_600_000,
  ]
  let stepMs = candidates[candidates.length - 1]
  let found = false
  for (const c of candidates) {
    if (alignedBucketCount(minMs, maxMs, c) <= safeMax) {
      stepMs = c
      found = true
      break
    }
  }
  if (!found) {
    stepMs = Math.max(stepMs, Math.ceil((spanMs + 1) / (safeMax - 1)))
    while (alignedBucketCount(minMs, maxMs, stepMs) > safeMax) {
      stepMs *= 2
    }
  }

  const startIdx = Math.floor(minMs / stepMs)
  const bucketCount = Math.min(safeMax, Math.max(1, alignedBucketCount(minMs, maxMs, stepMs)))
  const map = new Map<number, LevelBucket>()

  for (let offset = 0; offset < bucketCount; offset++) {
    const b = (startIdx + offset) * stepMs
    map.set(b, {
      bucketMs: b,
      endMs: b + stepMs,
      label: formatBucketLabel(b, spanMs),
      debug: 0,
      info: 0,
      warn: 0,
      error: 0,
      unknown: 0,
      total: 0,
    })
  }

  for (const e of dated) {
    const b = Math.floor(e.tsMs / stepMs) * stepMs
    const bucket = map.get(b)
    if (bucket !== undefined) {
      bucket[e.level] += 1
      bucket.total += 1
    }
  }

  return Array.from(map.values())
}

function classifyEvent(entry: ParsedLogEntry, summary: IndexActivitySummary): InsightEvent | null {
  const m = entry.msg
  const f = entry.fields
  const kbId = asString(f.kb_id ?? f.knowledge_base_id)
  const versionId = asString(f.version_id)
  const nodeId = asString(f.node_id)
  const term = f.term !== undefined ? asNumber(f.term) : undefined

  const make = (
    category: InsightCategory,
    severity: 'info' | 'warn' | 'bad',
    title: string,
    desc: string,
  ): InsightEvent => ({
    id: entry.id,
    tsMs: entry.tsMs,
    source: entry.source,
    category,
    severity,
    title,
    summary: desc,
    kbId,
    versionId,
    nodeId,
    term,
    rawEntry: entry,
  })

  // --- Raft 共识事件 ---
  if (m === 'became leader') {
    return make('raft', 'info', '当选 Leader', `node ${nodeId ?? '?'} 在 term ${term ?? '?'} 成为 Leader`)
  }
  if (m === 'starting election') {
    return make('raft', 'warn', '发起选主', `node ${nodeId ?? '?'} 在 term ${term ?? '?'} 发起新一轮选举`)
  }
  if (m.startsWith('stepping down:')) {
    return make('raft', 'warn', '退位为 Follower', m)
  }
  if (m.startsWith('requesting snapshot:')) {
    return make('raft', 'info', '触发 Raft 快照', m)
  }
  if (m.startsWith('proposal abandoned:')) {
    return make('raft', 'bad', '提案超时放弃', m)
  }

  // --- 索引构建、降级、LRU 与 GC ---
  if (m.startsWith('index: built by appending')) {
    summary.appendReuse += 1
    return make('index', 'info', '索引增量复用', `${kbId ?? ''} v${versionId ?? '?'} 复用父版本产物追加构建`)
  }
  if (m.startsWith('index: built from scratch')) {
    summary.fromScratch += 1
    return make('index', 'info', '索引全量构建', `${kbId ?? ''} v${versionId ?? '?'} 无可复用父产物，从头构建`)
  }
  if (m.startsWith('index: full rebuild')) {
    summary.fullRebuild += 1
    return make('index', 'info', '索引刷新重建', `${kbId ?? ''} v${versionId ?? '?'} 刷新量化码本全量重建`)
  }
  if (m === 'index build failed' || m.startsWith('index build panicked')) {
    summary.failed += 1
    return make('index', 'bad', '索引构建失败', `${kbId ?? ''} v${versionId ?? '?'} · ${asString(f.error) ?? m}`)
  }
  if (m.startsWith('index: answering by scanning')) {
    summary.bruteForceFallbacks += 1
    return make('index', 'warn', '暴力扫描降级', `${kbId ?? ''} v${versionId ?? '?'} 索引尚未就绪，降级为暴力扫描`)
  }
  if (m.startsWith('index: over capacity and nothing is evictable')) {
    summary.lruOverCapacity += 1
    return make('index', 'warn', 'LRU 缓存超限', '内存索引超限且所有版本均在查询占用中，暂时无法驱逐')
  }
  if (m === 'index: gc: collected dead vectors') {
    summary.gcCollected += 1
    return make('gc', 'info', '死向量 GC 完成', `${kbId ?? ''} v${versionId ?? '?'} 完成死向量清理`)
  }
  if (m.startsWith('index: gc: skipping collection')) {
    summary.gcSkipped += 1
    return make('gc', 'warn', 'GC 跳过（副本不足）', `${kbId ?? ''} v${versionId ?? '?'} 剩余服务副本不足，跳过清理`)
  }

  // --- WAL 与持久化风险 ---
  if (m.startsWith('WAL.WriteVersionID failed')) {
    return make('wal', 'bad', 'WAL 写入失败', `${kbId ?? ''} v${versionId ?? '?'} 崩溃恢复存在风险`)
  }
  if (m === 'plane: reclaimed recorded changes') {
    return make('wal', 'info', 'WAL 变更已回收', m)
  }

  // --- 副本同步与删除对账 ---
  if (m === 'plane: backfill source selected') {
    return make('sync', 'info', '副本增量追赶', `${kbId ?? ''} 选定数据源执行增量追赶`)
  }
  if (m === 'plane: full-state transfer source selected' || m.startsWith('plane: backfilled via full-state transfer')) {
    return make('sync', 'warn', '副本全量拉取', `${kbId ?? ''} 触发全量状态传输`)
  }
  if (m === 'plane: fetched an index artifact from a peer instead of building') {
    return make('sync', 'info', '拉取对端索引产物', `${kbId ?? ''} v${versionId ?? '?'} 直接复用对端索引产物`)
  }
  if (m === 'plane: periodic deletion sweep reclaimed local leftovers') {
    return make('gc', 'info', '删除对账清理完成', '周期性删除对账回收了本地残留数据')
  }
  if (m.startsWith('plane: giving up on a local terminal-version reclaim')) {
    return make('gc', 'bad', '终态版本回收放弃', `${kbId ?? ''} v${versionId ?? '?'} 需人工介入清理`)
  }

  return null
}

function extractQueryTiming(entry: ParsedLogEntry): QueryTimingSample | null {
  if (entry.msg !== 'query: stage timings' || !entry.isJson) return null
  const f = entry.fields
  const totalUs = asNumber(f.total_us)
  const active = asNumber(f.active_us)
  const meta = asNumber(f.meta_us)
  const bloom = asNumber(f.bloom_us)
  const search = asNumber(f.search_us)
  const filter = asNumber(f.filter_us)
  const agg = asNumber(f.agg_us)
  const read = asNumber(f.read_us)
  const sum = active + meta + bloom + search + filter + agg + read
  const other = Math.max(0, totalUs - sum)

  return {
    id: entry.id,
    tsMs: entry.tsMs,
    source: entry.source,
    kbId: asString(f.kb_id) ?? '—',
    topK: asNumber(f.top_k),
    candidates: asNumber(f.candidates),
    matchedDocs: asNumber(f.matched_docs),
    vcmHit: asString(f.vcm_hit) ?? 'none',
    totalUs,
    stages: { active, meta, bloom, search, filter, agg, read, other },
  }
}

function extractWriteTiming(entry: ParsedLogEntry): WriteTimingSample | null {
  if (entry.msg !== 'service: create version timings' || !entry.isJson) return null
  const f = entry.fields
  const totalUs = asNumber(f.total_us)
  const gate = asNumber(f.gate_us)
  const convert = asNumber(f.convert_us)
  const execute = asNumber(f.execute_us)
  const other = Math.max(0, totalUs - (gate + convert + execute))

  return {
    id: entry.id,
    tsMs: entry.tsMs,
    source: entry.source,
    kbId: asString(f.kb_id) ?? '—',
    versionId: asString(f.version_id) ?? '?',
    changes: asNumber(f.changes),
    totalUs,
    stages: { gate, convert, execute, other },
  }
}

/**
 * 聚合多来源日志并提取所有可视化洞察。
 */
export function analyzeLogs(sources: ReadonlyArray<{ source: string; lines: readonly string[] }>): LogInsights {
  const entries: ParsedLogEntry[] = []
  for (const s of sources) {
    entries.push(...parseLogLines(s.lines, s.source))
  }

  // 有时间戳的按时间正序排列，无时间戳的保持相对顺序
  entries.sort((a, b) => {
    if (a.tsMs !== null && b.tsMs !== null) return a.tsMs - b.tsMs
    if (a.tsMs !== null) return -1
    if (b.tsMs !== null) return 1
    return 0
  })

  const levelCounts: Record<LogLevel, number> = {
    debug: 0,
    info: 0,
    warn: 0,
    error: 0,
    unknown: 0,
  }

  const indexSummary: IndexActivitySummary = {
    appendReuse: 0,
    fromScratch: 0,
    fullRebuild: 0,
    failed: 0,
    bruteForceFallbacks: 0,
    lruOverCapacity: 0,
    gcCollected: 0,
    gcSkipped: 0,
  }

  const events: InsightEvent[] = []
  const raftEvents: InsightEvent[] = []
  const queryTimings: QueryTimingSample[] = []
  const writeTimings: WriteTimingSample[] = []

  for (const e of entries) {
    levelCounts[e.level] += 1

    const ev = classifyEvent(e, indexSummary)
    if (ev !== null) {
      events.push(ev)
      if (ev.category === 'raft') raftEvents.push(ev)
    }

    const qt = extractQueryTiming(e)
    if (qt !== null) queryTimings.push(qt)

    const wt = extractWriteTiming(e)
    if (wt !== null) writeTimings.push(wt)
  }

  return {
    entries,
    levelCounts,
    buckets: buildBuckets(entries),
    events,
    raftEvents,
    indexSummary,
    queryTimings,
    writeTimings,
  }
}

export function formatTimeMs(tsMs: number | null): string {
  if (tsMs === null) return '—'
  const d = new Date(tsMs)
  const hh = String(d.getHours()).padStart(2, '0')
  const mm = String(d.getMinutes()).padStart(2, '0')
  const ss = String(d.getSeconds()).padStart(2, '0')
  const ms = String(d.getMilliseconds()).padStart(3, '0')
  return `${hh}:${mm}:${ss}.${ms}`
}

export function formatDurationUs(us: number): string {
  if (us < 1000) return `${Math.round(us)} µs`
  if (us < 1_000_000) return `${(us / 1000).toFixed(1)} ms`
  return `${(us / 1_000_000).toFixed(2)} s`
}
