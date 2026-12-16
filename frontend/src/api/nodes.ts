import { request } from './index'

export type NodeState = 'ACCEPTING' | 'STALE' | 'DRAINING' | 'OFFLINE'

export type NodeOccupancy = {
  slot: number
  crawl_run_id: string
  generation: number
}

export type ExecutionNode = {
  node_id: string
  state: NodeState
  heartbeat_valid: boolean
  observed_at: number | null
  capacity: number
  used: number
  available: number
  labels?: string[]
  supported_profiles?: string[]
  occupied: NodeOccupancy[]
}

export type NodeListResponse = {
  deployment_id: string
  pool: string
  nodes: ExecutionNode[]
}

export type NodeOperation = 'register' | 'drain' | 'resume'

export const nodeStateLabels: Record<NodeState, string> = {
  ACCEPTING: '接收中',
  STALE: '心跳陈旧',
  DRAINING: '排空中',
  OFFLINE: '已停收',
}

export const listNodes = (deploymentId: string) =>
  request<NodeListResponse>(`deployments/${encodeURIComponent(deploymentId)}/nodes`)

export const operateNode = (deploymentId: string, nodeId: string, operation: NodeOperation) =>
  request<ExecutionNode>(
    `deployments/${encodeURIComponent(deploymentId)}/nodes/${encodeURIComponent(nodeId)}/${operation}`,
    {},
  )
