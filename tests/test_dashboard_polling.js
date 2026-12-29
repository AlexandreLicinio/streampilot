const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const source = fs.readFileSync('streampilot/view/dashboard.html', 'utf8');
const start = source.indexOf('function startPolling(){');
const end = source.indexOf('if (document.readyState', start);
const timers = [];
const releases = [];
let calls = 0;
const context = {
  document: { querySelectorAll: () => [{ dataset: { deviceId: '1' } }] },
  setTimeout: (callback, delay) => timers.push({ callback, delay }),
  setInterval: (callback, delay) => timers.push({ callback, delay }),
  pollOne: () => {
    calls++;
    return new Promise(resolve => releases.push(resolve));
  },
};
vm.runInNewContext(source.slice(start, end) + '\nstartPolling();', context);
assert.equal(calls, 1);
assert.equal(timers.length, 0, 'No refresh may overlap an unresolved request');
releases.shift()();
setImmediate(() => {
  assert.equal(timers.length, 1);
  const timer = timers.shift();
  assert.equal(timer.delay, 5000);
  timer.callback();
  assert.equal(calls, 2);
  assert.equal(timers.length, 0);
  releases.shift()();
  setImmediate(() => {
    assert.equal(timers.length, 1);
    console.log('Dashboard polling does not overlap requests');
  });
});
