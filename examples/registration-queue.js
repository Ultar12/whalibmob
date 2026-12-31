'use strict';

function createKeyedTaskQueue({ concurrency, run, onError } = {}) {
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw new TypeError('concurrency must be a positive integer');
  }
  if (typeof run !== 'function') throw new TypeError('run must be a function');

  const pending = [];
  const keys = new Set();
  let active = 0;

  function drain() {
    while (active < concurrency && pending.length) {
      const job = pending.shift();
      active++;
      Promise.resolve()
        .then(() => run(job.value, job.key))
        .catch(async (error) => {
          try {
            if (typeof onError === 'function') await onError(error, job.value, job.key);
            else console.error('Queued task failed:', error?.message || error);
          } catch (reportError) {
            console.error('Queued task error handler failed:', reportError?.message || reportError);
          }
        })
        .finally(() => {
          keys.delete(job.key);
          active--;
          drain();
        });
    }
  }

  return {
    enqueue(key, value) {
      const normalized = String(key);
      if (keys.has(normalized)) return false;
      keys.add(normalized);
      pending.push({ key: normalized, value });
      drain();
      return true;
    },
    has(key) {
      return keys.has(String(key));
    },
    get activeCount() {
      return active;
    },
    get pendingCount() {
      return pending.length;
    },
  };
}

module.exports = { createKeyedTaskQueue };
