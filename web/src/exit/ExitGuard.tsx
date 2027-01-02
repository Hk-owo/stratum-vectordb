/**
 * 退出前的拦截与收尾（浏览器端）。
 *
 * 为什么分两个事件：`beforeunload` 在用户**还没决定**的时候就跑了，谁也不知道
 * 最后点的是"离开"还是"取消"。在那里发放弃请求，等于把"点了取消、继续干活"的
 * 用户的在途版本也一并放弃掉。`pagehide` 只在真正卸载时触发（`persisted` 为真
 * 表示进了 bfcache，页面还会回来），所以请求放那里。代价是拿不到结果——保留本机
 * 记录，下次打开「在途」面板还能看到。
 */
import { useEffect } from 'react'

import { apiBase, kbPath } from '../api/client'
import { cachedUnsettled, refreshUnsettled } from '../pending/store'
import { hasWork, workSnapshot } from './activity'

export function ExitGuard() {
  // 退出判据读的是同步镜像，所以启动时先把它填上。读失败不报错：镜像为空只会
  // 让这次退出少拦一次，不该因此让界面起不来。
  useEffect(() => {
    void refreshUnsettled().catch(() => {})
  }, [])

  useEffect(() => {
    function onBeforeUnload(e: BeforeUnloadEvent) {
      if (!hasWork(workSnapshot())) return
      // 只有给 returnValue 才会弹原生确认框；文案由浏览器定，改不了。
      e.preventDefault()
      e.returnValue = ''
    }

    function onPageHide(e: PageTransitionEvent) {
      if (e.persisted) return // 进 bfcache：页面还会回来，什么都不该放弃
      for (const w of cachedUnsettled()) {
        if (w.version_id === '') continue // 没有版本号，没有可放弃的对象
        // keepalive 让请求活过页面卸载。不 await（卸载时没有"之后"），
        // 也不删本机记录——送没送到只有服务端知道。
        void fetch(apiBase() + kbPath(w.knowledge_base_id, '/discard-version'), {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            knowledge_base_id: w.knowledge_base_id,
            version_id: w.version_id,
          }),
          keepalive: true,
        }).catch(() => {})
      }
    }

    window.addEventListener('beforeunload', onBeforeUnload)
    window.addEventListener('pagehide', onPageHide)
    return () => {
      window.removeEventListener('beforeunload', onBeforeUnload)
      window.removeEventListener('pagehide', onPageHide)
    }
  }, [])

  return null
}
