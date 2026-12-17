import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

export default defineConfig({
  plugins: [vue()],
  build: {
    rolldownOptions: {
      output: {
        codeSplitting: {
          groups: [
            { name: 'vendor-vue', test: /node_modules\/(?:vue|@vue)\//, priority: 20 },
            { name: 'vendor-element', test: /node_modules\/element-plus\//, priority: 15 },
            { name: 'vendor-icons', test: /node_modules\/lucide-vue-next\//, priority: 10 },
          ],
        },
      },
    },
  },
})
