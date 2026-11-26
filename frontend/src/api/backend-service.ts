import { request } from './client'
import { moduleMeta } from '@/data/modules'
import type { ActionResult, EntryRow, OverviewResult, PageResult } from '@/data/types'

export { moduleMeta }

export async function listEntries(
  key: string,
  filters: Record<string, string> = {},
): Promise<PageResult> {
  const query = new URLSearchParams(filters).toString()
  const response = await request(`/api/${key}?${query}`)
  if (!response.ok) throw new Error('业务数据读取失败')
  return await response.json()
}

export async function createEntry(
  key: string,
  values: Record<string, string>,
): Promise<ActionResult> {
  const response = await request(`/api/${key}`, {
    method: 'POST',
    body: JSON.stringify({ values }),
  })
  return await response.json()
}

export async function runAction(
  key: string,
  id: number,
  action: string,
  remark?: string,
): Promise<ActionResult> {
  const response = await request(`/api/${key}/${id}/actions`, {
    method: 'POST',
    body: JSON.stringify({ action, remark }),
  })
  return await response.json()
}

// ---- 断点续采：持久化恢复回执、窗口领用与幂等补交 ----

const RECOVERY_BASE = '/api/recovery'

export async function recoveryClaim(payload: {
  source_system: string
  entity_code: string
  job_no?: string
  size?: number
  entry_mode?: string
}) {
  const response = await request(`${RECOVERY_BASE}/claim`, {
    method: 'POST',
    body: JSON.stringify(payload),
  })
  return await response.json()
}

export async function recoveryConfirm(business_no: string, job_no?: string) {
  const response = await request(`${RECOVERY_BASE}/receipts/confirm`, {
    method: 'POST',
    body: JSON.stringify({ business_no, job_no }),
  })
  return await response.json()
}

export async function recoveryResubmit(business_no: string, job_no?: string) {
  const response = await request(`${RECOVERY_BASE}/receipts/resubmit`, {
    method: 'POST',
    body: JSON.stringify({ business_no, job_no }),
  })
  return await response.json()
}

export async function recoveryMigrate() {
  const response = await request(`${RECOVERY_BASE}/migrate`, { method: 'POST' })
  return await response.json()
}

export async function recoveryState() {
  const response = await request(`${RECOVERY_BASE}/state`)
  if (!response.ok) throw new Error('恢复状态读取失败')
  return await response.json()
}

export async function recoverySetMode(mode: string, reason = '') {
  const response = await request(`${RECOVERY_BASE}/entry-mode`, {
    method: 'POST',
    body: JSON.stringify({ mode, reason }),
  })
  return await response.json()
}

export async function recoveryCheckpoints() {
  const response = await request(`${RECOVERY_BASE}/checkpoints`)
  if (!response.ok) throw new Error('游标核定数据读取失败')
  return await response.json()
}

export async function downloadEntries(
  key: string,
  filters: Record<string, string> = {},
): Promise<void> {
  const query = new URLSearchParams(filters).toString()
  const response = await request(`/api/${key}/export?${query}`)
  if (!response.ok) throw new Error('业务数据导出失败')
  const url = URL.createObjectURL(await response.blob())
  const anchor = document.createElement('a')
  anchor.href = url
  anchor.download = `${key}.csv`
  document.body.appendChild(anchor)
  anchor.click()
  document.body.removeChild(anchor)
  URL.revokeObjectURL(url)
}

export async function loadOverview(): Promise<OverviewResult> {
  const response = await request('/api/overview')
  if (!response.ok) throw new Error('运营概览读取失败')
  return await response.json()
}
