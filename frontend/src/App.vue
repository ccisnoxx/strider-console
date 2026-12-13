<script setup lang="ts">
import { ref } from 'vue'
import { ElConfigProvider, ElDropdown, ElDropdownItem, ElDropdownMenu } from 'element-plus'
import zhCn from 'element-plus/es/locale/lang/zh-cn'
import { ChevronDown, FastForward, LogOut } from 'lucide-vue-next'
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
    <header class="topbar">
      <div class="brand"><FastForward :size="29" fill="currentColor" :stroke-width="0.6" />Strider Console</div>
      <ElDropdown v-if="session" trigger="click" @command="signOut">
        <button class="account" aria-label="账号菜单">
          <b>{{ session.name[0].toUpperCase() }}</b>
          <span>{{ session.name }}</span><ChevronDown :size="17" />
        </button>
        <template #dropdown>
          <ElDropdownMenu>
            <ElDropdownItem command="logout"><LogOut :size="16" />退出登录</ElDropdownItem>
          </ElDropdownMenu>
        </template>
      </ElDropdown>
    </header>
    <p v-if="logoutError && session" role="alert">{{ logoutError }}</p>
    <Projects v-if="session" />
    <Login v-else />
  </ElConfigProvider>
</template>
