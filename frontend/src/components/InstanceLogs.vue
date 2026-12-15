<script setup lang="ts">
import LogViewport from './shared/LogViewport.vue'
import type { Detail } from '../api/runs'

defineProps<{ run: Detail }>()
</script>

<template>
  <LogViewport :run="run" />
</template>
