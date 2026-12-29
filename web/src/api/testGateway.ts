import { setApiBase } from './client'

export function useTestGateway() {
  const url = process.env.STRATUM_GATEWAY
  if (!url) throw new Error('请设置 STRATUM_GATEWAY 指向独占的测试网关')
  setApiBase(url)
}
