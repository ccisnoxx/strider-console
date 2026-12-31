import { existsSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig } from '@playwright/test'

const __dirname = dirname(fileURLToPath(import.meta.url))
const port = Number(process.env.PLAYWRIGHT_E2E_PORT || '28765')
const repoRoot = resolve(__dirname, '..')
const venvPython = resolve(repoRoot, '.venv', 'bin', 'python')
const pythonBin = process.env.PLAYWRIGHT_PYTHON || (existsSync(venvPython) ? venvPython : 'python3')
const chromeChannel = process.env.PLAYWRIGHT_CHANNEL || undefined

export default defineConfig({
  testDir: './e2e',
  timeout: 30_000,
  expect: { timeout: 10_000 },
  retries: 0,
  forbidOnly: !!process.env.CI,
  workers: 1,
  reporter: 'list',
  use: {
    baseURL: `http://127.0.0.1:${port}`,
    headless: true,
    ...(chromeChannel ? { channel: chromeChannel } : {}),
    trace: 'retain-on-failure',
  },
  webServer: {
    command: `"${pythonBin}" e2e/serve_e2e_app.py`,
    url: `http://127.0.0.1:${port}/healthz`,
    reuseExistingServer: false,
    gracefulShutdown: { signal: 'SIGTERM', timeout: 5000 },
    timeout: 25_000,
    env: {
      ...process.env,
      PLAYWRIGHT_E2E_PORT: String(port),
    },
  },
})
