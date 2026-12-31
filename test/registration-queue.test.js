'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createKeyedTaskQueue } = require('../examples/registration-queue');

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

const flush = () => new Promise((resolve) => setImmediate(resolve));

test('keyed task queue runs different registration requests concurrently and queues the rest', async () => {
  const started = [];
  const gates = new Map(['a', 'b', 'c'].map((key) => [key, deferred()]));
  const queue = createKeyedTaskQueue({
    concurrency: 2,
    run: async (_value, key) => {
      started.push(key);
      await gates.get(key).promise;
    },
  });

  assert.equal(queue.enqueue('a', {}), true);
  assert.equal(queue.enqueue('b', {}), true);
  assert.equal(queue.enqueue('c', {}), true);
  assert.equal(queue.enqueue('a', {}), false, 'a phone cannot be requested twice while queued or running');
  await flush();
  assert.deepEqual(started, ['a', 'b']);
  assert.equal(queue.activeCount, 2);
  assert.equal(queue.pendingCount, 1);

  gates.get('a').resolve();
  await flush();
  assert.deepEqual(started, ['a', 'b', 'c']);

  gates.get('b').resolve();
  gates.get('c').resolve();
  await flush();
  assert.equal(queue.activeCount, 0);
  assert.equal(queue.has('a'), false);
  assert.equal(queue.enqueue('a', {}), true, 'a phone can be retried after its task finishes');
  await flush();
  assert.equal(queue.activeCount, 0);
});
