<script setup lang="ts">
import { ref } from 'vue'
import { ElConfigProvider } from 'element-plus'
import zhCn from 'element-plus/es/locale/lang/zh-cn'
import { FastForward } from 'lucide-vue-next'
import { session } from './stores/session'
import { logout, message } from './api'
import Login from './views/Login.vue'
import Projects from './views/Projects.vue'

const logoutError = ref('')

async function signOut() {
  logoutError.value = ''
  try {
    await logout()
  } catch (error) {
    if (session.value) logoutError.value = message(error)
  }
}
</script>

<template>
  <ElConfigProvider :locale="zhCn">
    <Projects
      v-if="session"
      :user-name="session.name"
      :logout-error="logoutError"
      @logout="signOut"
    />
    <template v-else>
      <header class="auth-topbar glass-surface">
        <div class="auth-brand">
          <span class="auth-brand-mark"><FastForward :size="18" fill="currentColor" :stroke-width="0.8" /></span>
          <span>Strider Console</span>
        </div>
      </header>
      <Login />
    </template>
  </ElConfigProvider>
</template>

<style scoped>
.auth-topbar {
  height: 60px;
  padding: 0 clamp(16px, 3vw, 32px);
  display: flex;
  align-items: center;
  border-radius: 0;
  border-left: 0;
  border-right: 0;
  border-top: 0;
}
.auth-brand {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  font-size: 16px;
  font-weight: 700;
  letter-spacing: -0.02em;
  color: #ffffff;
}
.auth-brand-mark {
  display: grid;
  place-items: center;
  width: 30px;
  height: 30px;
  border-radius: 8px;
  background: var(--btn-primary-bg);
  color: var(--btn-primary-text);
}
</style>
