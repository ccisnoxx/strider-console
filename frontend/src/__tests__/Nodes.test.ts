import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import type { Detail } from '../api'

const listNodesMock = vi.fn()

vi.mock('../api/nodes', async importOriginal => {
  const actual = await importOriginal<typeof import('../api/nodes')>()
  return { ...actual, listNodes: (...args: unknown[]) => listNodesMock(...args) }
})

import Nodes from '../views/Nodes.vue'

const scope = {
  project_id: 'proj_test',
  environment: 'prod',
  role: 'operator',
  default_deployment_id: 'dep_test',
  deployments: [
    {
      deployment_id: 'dep_test',
      release_id: 'rel_test',
      git_sha: 'a'.repeat(40),
      image_digest: 'sha256:test',
      framework_version: '1.0',
      ready: true,
      reason: null,
      capacity: 2,
      observed_at: 1_900_000_000,
    },
  ],
} as unknown as Detail

describe('Nodes.vue heartbeat projection', () => {
  beforeEach(() => listNodesMock.mockReset())

  it('renders heartbeat validity and observed timestamp from the node API', async () => {
    listNodesMock.mockResolvedValue({
      deployment_id: 'dep_test',
      pool: 'pool_test',
      nodes: [
        {
          node_id: 'node_1',
          state: 'ACCEPTING',
          heartbeat_valid: true,
          observed_at: 1_900_000_000,
          capacity: 2,
          used: 1,
          available: 1,
          occupied: [],
        },
      ],
    })

    const wrapper = mount(Nodes, {
      props: { scope },
      global: { stubs: { ActionDialog: { template: '<div />' } } },
    })
    await flushPromises()

    expect(listNodesMock).toHaveBeenCalledWith('dep_test')
    expect(wrapper.text()).toContain('心跳与能力核验一致')
    expect(wrapper.text()).toContain('2030-03-17 17:46:40 UTC')
    wrapper.unmount()
  })
})
