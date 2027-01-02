import { useEffect, useState } from 'react'

import { apiBase } from '../api/client'

/**
 * 连接状态与测试。
 *
 * 浏览器里的前端由 gateway 同源提供（`-static`），地址由当前打开页面的 origin 决定；
 * 网关有意不设 CORS 头，因此此处的 gateway 地址只读，支持一键测试连通性。
 */
export function SettingsDialog({ open, onClose }: { open: boolean; onClose: () => void }) {
  const [url, setUrl] = useState('')
  const [testing, setTesting] = useState(false)
  const [testResult, setTestResult] = useState<string | null>(null)

  useEffect(() => {
    if (!open) return
    setTestResult(null)
    setUrl(apiBase() || window.location.origin)
  }, [open])

  if (!open) return null

  async function test(target: string) {
    setTesting(true)
    setTestResult(null)
    try {
      const res = await fetch(`${target.replace(/\/+$/, '')}/api/health`)
      const body = (await res.json().catch(() => null)) as { status?: string } | null
      setTestResult(
        res.ok
          ? `通了：${body?.status ?? 'ok'}`
          : `网关回了 HTTP ${res.status}（地址对，但后端可能没起来）`,
      )
    } catch (err) {
      setTestResult(
        `连不上：${err instanceof Error ? err.message : String(err)}` +
          '（可能是地址错、服务没起，或浏览器下的跨域限制）',
      )
    } finally {
      setTesting(false)
    }
  }

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal" onClick={(e) => e.stopPropagation()}>
        <h2 className="modal-title">连接设置</h2>

        <label className="field">
          <span>gateway 地址</span>
          <input
            type="text"
            value={url}
            readOnly
            disabled
            placeholder="http://127.0.0.1:8081"
          />
        </label>

        <p className="muted small">
          Web 控制台与网关同源（由 gateway 提供静态资源），地址由当前打开页面的地址决定。
          要连别的集群，请直接打开目标 gateway 地址，或使用 <code>stratumctl</code> CLI 直连服务站。
        </p>

        {testResult !== null && <p className="notice">{testResult}</p>}

        <div className="modal-actions">
          <button
            type="button"
            disabled={testing || url.trim() === ''}
            onClick={() => void test(url)}
          >
            {testing ? '测试中…' : '测试连接'}
          </button>
          <button type="button" onClick={onClose}>
            关闭
          </button>
        </div>
      </div>
    </div>
  )
}
