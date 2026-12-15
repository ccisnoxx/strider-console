<script setup lang="ts">
import { ref } from 'vue'
import { ElButton, ElInput } from 'element-plus'
import { login, message } from '../api'
import { expired } from '../stores/session'

const name = ref('')
const password = ref('')
const busy = ref(false)
const errorText = ref(expired.value ? '会话已过期，请重新登录。' : '')

async function submit() {
  if (busy.value) return
  busy.value = true
  errorText.value = ''
  try {
    await login(name.value.trim(), password.value)
  } catch (error) {
    errorText.value = message(error)
  } finally {
    password.value = ''
    busy.value = false
  }
}
</script>

<template>
  <main class="login-shell">
    <section class="login glass-surface" aria-label="控制台登录">
      <h1>登录控制台</h1>
      <p class="login-sub">会话仅保留在当前标签页内存，所有操作均由服务端实时鉴权。</p>
      <form @submit.prevent="submit">
        <label>
          用户名
          <ElInput v-model="name" size="large" required maxlength="64" autocomplete="username" />
        </label>
        <label>
          密码
          <ElInput
            v-model="password"
            type="password"
            size="large"
            required
            maxlength="256"
            autocomplete="current-password"
          />
        </label>
        <p v-if="errorText" role="alert">{{ errorText }}</p>
        <ElButton type="primary" native-type="submit" size="large" :loading="busy">登录</ElButton>
      </form>
    </section>
  </main>
</template>
