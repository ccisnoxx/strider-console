import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import type { Detail } from '../api'

const listNodesMock = vi.fn()
const operateMock = vi.fn()

vi.mock('../api/nodes', async importOriginal => {
  const actual = await importOriginal<typeof import('../api/nodes')>()
  return {
    ...actual,
    listNodes: (...args: unknown[]) => listNodesMock(...args),
    operateNode: (...args: unknown[]) => operateMock(...args),
  }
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
  beforeEach(() => {
    listNodesMock.mockReset()
    operateMock.mockReset()
  })

  it.each(['切换部署', '撤销角色'])('%s 时关闭原节点确认框，迟到结果不影响当前页面', async change => {
    const node = {
      node_id: 'node_old', state: 'ACCEPTING', heartbeat_valid: true, observed_at: null,
      capacity: 1, used: 0, available: 1, occupied: [],
    }
    listNodesMock.mockImplementation(async id => ({
      deployment_id: id, pool: id, nodes: id === 'dep_test' ? [node] : [],
    }))
    let finish!: () => void
    operateMock.mockImplementation(() => new Promise(resolve => {
      finish = () => resolve({ ...node, state: 'DRAINING' })
    }))
    const both = { ...scope, deployments: [...scope.deployments, { ...scope.deployments[0], deployment_id: 'dep_new' }] }
    const wrapper = mount(Nodes, {
      props: { scope: both },
      global: { stubs: { ActionDialog: { template: '<div class="dialog"><slot name="footer"/></div>' } } },
    })
    await flushPromises()
    await wrapper.get('.actions button').trigger('click')
    await wrapper.get('.dialog button:last-child').trigger('click')
    expect(operateMock).toHaveBeenCalledWith('dep_test', 'node_old', 'drain')
    if (change === '切换部署') await wrapper.get('select').setValue('dep_new')
    else await wrapper.setProps({ scope: { ...both, role: 'viewer' } })
    await flushPromises()
    expect(wrapper.find('.dialog').exists()).toBe(false)
    const calls = listNodesMock.mock.calls.length
    finish()
    await flushPromises()
    expect(listNodesMock).toHaveBeenCalledTimes(calls)
    expect(wrapper.text()).not.toContain('node_old')
    wrapper.unmount()
  })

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
