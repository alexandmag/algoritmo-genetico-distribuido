// Testes unitários do controle de réplicas e da injeção de falhas (sem rede).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { JobCoordinator } from '../src/coordinator.js';
import { FaultInjector, faultOptions } from '../src/faults.js';
import { LamportClock } from '../src/lamport.js';
import { ReplicaStore, isNewer } from '../src/replica.js';

const job = (jobId = 'job-a') => ({
  jobId,
  cities: [
    { x: 0, y: 0 },
    { x: 1, y: 0 },
    { x: 1, y: 1 },
  ],
  params: { epochs: 10 },
  seed: 1,
});
const state = (version, extra = {}) => ({ job: job(), members: [1, 2, 3], version, progress: [], best: null, done: false, ...extra });

test('a réplica guarda só versões mais novas, com desempate pelo ID do remetente', () => {
  const store = new ReplicaStore();
  assert.equal(store.offer(state(10), 3), true);
  assert.equal(store.offer(state(9), 3), false, 'versão antiga é descartada');
  assert.equal(store.offer(state(10), 2), false, 'mesma versão de um ID menor é descartada');
  assert.equal(store.offer(state(10), 4), true, 'mesma versão de um ID maior vence');
  assert.equal(store.offer(state(12), 1), true);
  assert.equal(store.state.version, 12);
  assert.equal(store.forJob('job-a').version, 12);
  assert.equal(store.forJob('outro'), null);
  assert.equal(isNewer(5, 1, 4, 9), true);
});

test('a injeção de falhas perde mensagens na ida ou na volta conforme as taxas', () => {
  const always = new FaultInjector({ dropRate: 1 });
  assert.equal(always.plan().drop, 'request');
  const replies = new FaultInjector({ dropReplyRate: 1 });
  assert.equal(replies.plan().drop, 'reply');
  const none = new FaultInjector();
  assert.equal(none.enabled, false);
  assert.deepEqual(none.plan(), { delay: 0, drop: null });
  const delayed = new FaultInjector({ delayMs: [10, 20] });
  const { delay } = delayed.plan();
  assert.ok(delay >= 10 && delay <= 20);
  assert.equal(always.dropped, 1);
  assert.deepEqual(faultOptions({ drop: '0.2', delay: '0-50' }), { dropRate: 0.2, delayMs: [0, 50] });
});

// Nó falso: só o que o coordenador usa.
function fakeNode(dir) {
  const stops = [];
  const node = {
    id: 2,
    clock: new LamportClock(),
    resultsDir: dir,
    detector: { alivePeers: () => [] },
    coordinator: null,
    local() {},
    log: { info() {} },
    isAlive: () => false,
    peerJob: () => '',
    call: async () => ({ ok: true }),
    onStopJob: (request) => stops.push(request),
  };
  return { node, stops };
}

test('um novo primário que recebe uma réplica de job concluído encerra o job com o resultado dela', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ag-replica-'));
  try {
    const { node, stops } = fakeNode(dir);
    const best = { tour: [0, 2, 1], length: 3.41 };
    const coordinator = new JobCoordinator({ node, job: job(), members: [1, 2] });
    node.coordinator = coordinator;
    coordinator.restore(state(50, { members: [1, 2, 3], best, done: true, progress: [{ nodeId: 1, epoch: 10, finished: true, length: 3.41 }] }));
    assert.ok(coordinator.version > 0, 'o estado restaurado ganha uma versão nova');
    assert.deepEqual(coordinator.members, [1, 2, 3]);
    coordinator.activate([]);
    assert.equal(coordinator.done, true);
    await new Promise((resolve) => setTimeout(resolve, 10)); // StopJob sai depois da replicação síncrona
    assert.equal(stops.length, 1, 'o próprio nó recebe o StopJob');
    assert.equal(stops[0].best.length, 3.41);
    const saved = JSON.parse(fs.readFileSync(path.join(dir, 'job-a.json'), 'utf8'));
    assert.equal(saved.bestLength, 3.41);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('a réplica não piora a melhor rota que o novo primário já conhece', () => {
  const { node } = fakeNode(os.tmpdir());
  const coordinator = new JobCoordinator({ node, job: job(), members: [1, 2] });
  node.coordinator = coordinator;
  coordinator.best = { tour: [0, 1, 2], length: 3.0 };
  coordinator.restore(state(10, { best: { tour: [0, 2, 1], length: 3.5 } }));
  assert.equal(coordinator.best.length, 3.0);
  coordinator.restore(state(11, { best: { tour: [2, 1, 0], length: 2.5 } }));
  assert.equal(coordinator.best.length, 2.5);
});
