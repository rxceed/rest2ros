import adapter from '@sveltejs/adapter-bun';
import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vite';

export default defineConfig({
  plugins: [
    sveltekit({
      adapter: adapter(),
      // ponytail: wildcard trustedOrigins matches wildcard CORS (*); narrow both if exposed beyond a trusted LAN.
      csrf: { trustedOrigins: ['*'] },
    }),
  ],
});
