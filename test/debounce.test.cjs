const test = require('node:test');
const assert = require('node:assert/strict');
const { Server } = require('@hocuspocus/server');

test('rapid snapshots coalesce to one latest store call', async () => {
  const stored = [];
  const server = new Server({
    debounce: 60,
    maxDebounce: 240,
  });
  try {
    const pending = [];
    for (let i = 1; i <= 6; i++) {
      pending.push(server.hocuspocus.debouncer.debounce('debounce-test',
        () => { stored.push(`Edit ${i}`); }, 60, 240));
    }
    await Promise.all(pending);
    await new Promise(resolve => setTimeout(resolve, 100));
    assert.deepEqual(stored, ['Edit 6']);
  } finally {
    await server.destroy();
  }
});
