import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    allowOnly: false,
    // Tests that store a session wait for the disk. A flush on a busy CI runner has taken longer than the defaults, which
    // are 1 second for expect.poll and 5 seconds for a test.
    expect: { requireAssertions: true, poll: { timeout: 10_000 } },
    testTimeout: 30_000,
  },
});
