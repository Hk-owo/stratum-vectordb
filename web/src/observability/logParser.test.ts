import { describe, expect, it } from 'vitest'

import { analyzeLogs, parseLogLine } from './logParser'

describe('logParser', () => {
  it('parses zap JSON log lines with float seconds timestamps and business fields', () => {
    const line = JSON.stringify({
      level: 'info',
      ts: 1735732800.5,
      caller: 'kvraft/transport.go:452',
      msg: 'became leader',
      node_id: 1,
      term: 4,
    })

    const entry = parseLogLine(line, 'node 1 · stratum', 0)
    expect(entry.isJson).toBe(true)
    expect(entry.level).toBe('info')
    expect(entry.tsMs).toBe(1735732800500)
    expect(entry.msg).toBe('became leader')
    expect(entry.caller).toBe('kvraft/transport.go:452')
    expect(entry.fields).toEqual({ node_id: 1, term: 4 })
  })

  it('falls back cleanly for plain text log lines', () => {
    const line = '2027/01/01 20:00:01 WARN vecstore cache almost full'
    const entry = parseLogLine(line, 'node 1 · vecstore', 2)
    expect(entry.isJson).toBe(false)
    expect(entry.level).toBe('warn')
    expect(entry.tsMs).not.toBeNull()
    expect(entry.msg).toBe('WARN vecstore cache almost full')
  })

  it('extracts Raft, index, sync, GC events and query/write stage timings across sources', () => {
    const baseTs = 1735732800
    const node1Lines = [
      JSON.stringify({ level: 'info', ts: baseTs + 1, msg: 'starting election', node_id: 1, term: 2 }),
      JSON.stringify({ level: 'info', ts: baseTs + 2, msg: 'became leader', node_id: 1, term: 2 }),
      JSON.stringify({
        level: 'info',
        ts: baseTs + 10,
        msg: 'index: built by appending to the parent version\'s artifact (§8.6c)',
        kb_id: 'kb-a',
        version_id: 5,
      }),
      JSON.stringify({
        level: 'info',
        ts: baseTs + 12,
        msg: 'index: answering by scanning a version whose index is not built yet',
        kb_id: 'kb-a',
        version_id: 6,
      }),
      JSON.stringify({
        level: 'debug',
        ts: baseTs + 15,
        msg: 'query: stage timings',
        kb_id: 'kb-a',
        top_k: 5,
        candidates: 40,
        matched_docs: 5,
        vcm_hit: 'hot',
        active_us: 100,
        meta_us: 200,
        bloom_us: 300,
        search_us: 1200,
        filter_us: 400,
        agg_us: 50,
        read_us: 700,
        total_us: 3100,
      }),
      JSON.stringify({
        level: 'debug',
        ts: baseTs + 20,
        msg: 'service: create version timings',
        kb_id: 'kb-a',
        version_id: 7,
        changes: 3,
        gate_us: 120,
        convert_us: 80,
        execute_us: 5000,
        total_us: 5300,
      }),
    ]

    const node2Lines = [
      JSON.stringify({
        level: 'warn',
        ts: baseTs + 11,
        msg: 'index: over capacity and nothing is evictable; the overage lasts until the in-flight searches release',
      }),
      JSON.stringify({
        level: 'error',
        ts: baseTs + 16,
        msg: 'index build failed',
        kb_id: 'kb-b',
        version_id: 2,
        error: 'vecstore unavailable',
      }),
      JSON.stringify({
        level: 'info',
        ts: baseTs + 18,
        msg: 'index: gc: collected dead vectors',
        kb_id: 'kb-a',
        version_id: 5,
      }),
    ]

    const insights = analyzeLogs([
      { source: 'node 1 · stratum', lines: node1Lines },
      { source: 'node 2 · stratum', lines: node2Lines },
    ])

    expect(insights.entries).toHaveLength(9)
    expect(insights.levelCounts.info).toBe(5)
    expect(insights.levelCounts.warn).toBe(1)
    expect(insights.levelCounts.error).toBe(1)
    expect(insights.levelCounts.debug).toBe(2)

    expect(insights.raftEvents).toHaveLength(2)
    expect(insights.raftEvents[1].title).toBe('当选 Leader')
    expect(insights.raftEvents[1].term).toBe(2)

    expect(insights.indexSummary.appendReuse).toBe(1)
    expect(insights.indexSummary.bruteForceFallbacks).toBe(1)
    expect(insights.indexSummary.lruOverCapacity).toBe(1)
    expect(insights.indexSummary.failed).toBe(1)
    expect(insights.indexSummary.gcCollected).toBe(1)

    expect(insights.queryTimings).toHaveLength(1)
    expect(insights.queryTimings[0].stages.search).toBe(1200)
    expect(insights.queryTimings[0].stages.other).toBe(150)

    expect(insights.writeTimings).toHaveLength(1)
    expect(insights.writeTimings[0].stages.execute).toBe(5000)
    expect(insights.writeTimings[0].stages.other).toBe(100)

    expect(insights.buckets.length).toBeGreaterThan(0)
  })

  it('caps bucket count even across extreme timestamp skew without dropping logs', () => {
    const t2002 = Date.parse('2002-01-01T00:00:00Z') / 1000
    const t2027 = Date.parse('2027-01-01T00:00:00Z') / 1000
    const insights = analyzeLogs([
      {
        source: 'node 1 · stratum',
        lines: [
          JSON.stringify({ level: 'info', ts: t2002, msg: 'old clock log' }),
          JSON.stringify({ level: 'error', ts: t2027, msg: 'current clock log' }),
        ],
      },
    ])

    expect(insights.buckets.length).toBeLessThanOrEqual(24)
    const totalInBuckets = insights.buckets.reduce((acc, b) => acc + b.total, 0)
    expect(totalInBuckets).toBe(2)
    for (const b of insights.buckets) {
      expect(b.endMs).toBeGreaterThan(b.bucketMs)
    }
  })

  it('rejects out-of-range timestamps like 5e19 without hanging and keeps the log entry', () => {
    const insights = analyzeLogs([
      {
        source: 'node 1 · stratum',
        lines: [
          JSON.stringify({ level: 'info', ts: 5e19, msg: 'corrupt future timestamp' }),
          JSON.stringify({ level: 'warn', ts: -100, msg: 'negative timestamp' }),
          JSON.stringify({ level: 'error', ts: 'not-a-date', msg: 'invalid date string' }),
        ],
      },
    ])

    expect(insights.entries).toHaveLength(3)
    expect(insights.entries.every((e) => e.tsMs === null)).toBe(true)
    expect(insights.buckets).toHaveLength(0)
  })
})
