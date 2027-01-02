import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'

import App from './App.tsx'
import './index.css'

const rootEl = document.getElementById('root')
if (rootEl === null) {
  // Vite's index.html owns this node. A missing one means the built asset and
  // the HTML no longer agree (e.g. dist/ served against a stale index.html),
  // so fail loudly instead of rendering into nothing.
  throw new Error('web/index.html is missing #root')
}

// 上面已判空；但 render() 是个闭包，TS 不在闭包里保留 narrowing，所以在这里
// 固定一次类型，免得每次引用都要再断言一遍。
const container: HTMLElement = rootEl

// 默认不重试：网关回的错误基本是语义性的（empty_changes / version_not_pending /
// index_not_ready），重试只会把同一个错误晚几秒再呈现一次。真正需要重试的是
// pending 层那条"等就绪"的循环，而它有服务端给的明确节奏（retry_after_ms）。
//
// refetchOnWindowFocus 关掉：这是控制台，切个窗口回来就重拉一遍会让人误以为
// 数据变了。
const queryClient = new QueryClient({
  defaultOptions: {
    queries: { retry: false, refetchOnWindowFocus: false },
  },
})

function render() {
  createRoot(container).render(
    <StrictMode>
      <QueryClientProvider client={queryClient}>
        <App />
      </QueryClientProvider>
    </StrictMode>,
  )
}

render()
