// Testes de tolerância a falhas (2ª entrega): reintegração de nós, controle de réplicas e
// conclusão do job com perda e atraso de mensagens. Processos reais na mesma máquina.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LocalCluster, agree, gaParams, row } from '../scripts/local-cluster.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test('backups recebem o estado do líder e um nó que cai e volta é reintegrado ao job', { timeout: 120000 }, async (t) => {
  const cluster = new LocalCluster([1, 2, 3]);
  t.after(() => cluster.destroy());
  cluster.startAll();
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 20000, 'nó 3 líder');

  const reply = await cluster.submit(1, gaParams(350));
  assert.ok(reply.accepted, reply.detail);

  // Replicação: os seguidores guardam uma cópia do estado do líder, com a melhor rota global.
  const replicated = await cluster.waitFor(
    (rows) => [1, 2].every((id) => row(rows, id).replicaVersion > 0 && row(rows, id).replicaBest > 0) && row(rows, 1).epoch >= 5,
    30000,
    'réplicas nos nós 1 e 2',
  );
  assert.ok(row(replicated, 1).replicaVersion <= row(replicated, 3).replicaVersion, 'o backup não pode estar à frente do primário');

  cluster.kill(1); // queda de uma ilha que não é o líder
  await cluster.waitFor((rows) => !row(rows, 3).alivePeers.includes(1), 15000, 'líder percebe a queda do nó 1');
  cluster.start(1);
  const back = await cluster.waitFor(
    (rows) => row(rows, 1).up && row(rows, 1).jobId === reply.jobId && row(rows, 1).jobState === 'running',
    20000,
    'nó 1 reintegrado',
  );
  assert.ok(row(back, 1).epoch > 0, 'a ilha reintegrada começa na época atual do job');
  const rejoin = cluster.events(3).find((e) => e.type === 'job.rejoin' && e.node === 1);
  assert.ok(rejoin?.startEpoch > 0, 'o líder registra a reintegração a partir de uma época > 0');

  await cluster.waitFor((rows) => [1, 2, 3].every((id) => row(rows, id).jobState === 'done'), 90000, 'job concluído');
  const result = cluster.result(reply.jobId);
  assert.ok(result.islands['1'].finished, 'a ilha reintegrada termina junto com as demais');
  assert.equal(result.islands['1'].epoch, 350);
});

test('o novo líder continua o job a partir da réplica do estado do líder anterior', { timeout: 120000 }, async (t) => {
  const cluster = new LocalCluster([1, 2, 3]);
  t.after(() => cluster.destroy());
  cluster.startAll();
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 20000, 'nó 3 líder');

  const reply = await cluster.submit(2, gaParams(300));
  assert.ok(reply.accepted, reply.detail);
  const before = await cluster.waitFor(
    (rows) => row(rows, 2).replicaBest > 0 && row(rows, 2).epoch >= 10,
    30000,
    'réplica no nó 2',
  );
  const replicaBest = row(before, 2).replicaBest;
  cluster.kill(3);

  await cluster.waitFor((rows) => agree(rows, [1, 2], 2), 20000, 'nó 2 eleito');
  const adopt = cluster.events(2).find((e) => e.type === 'job.adopt' && e.jobId === reply.jobId);
  assert.ok(adopt?.replicaVersion > 0, `o novo líder deveria partir da réplica (evento: ${JSON.stringify(adopt)})`);
  const after = await cluster.status();
  assert.ok(row(after, 2).replicaBest <= replicaBest, 'a melhor rota global não pode piorar na troca de líder');

  await cluster.waitFor((rows) => [1, 2].every((id) => row(rows, id).jobState === 'done'), 90000, 'job concluído');
  const result = cluster.result(reply.jobId);
  assert.equal(result.leader, 2);
  assert.ok(result.bestLength <= replicaBest);
});

test('conclui o job com perda e atraso de mensagens (injeção de falhas)', { timeout: 150000 }, async (t) => {
  const faults = { dropRate: 0.2, dropReplyRate: 0.1, delayMs: [0, 30] };
  const cluster = new LocalCluster([1, 2, 3], { faults });
  t.after(() => cluster.destroy());
  cluster.startAll();
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 40000, 'eleição concluída mesmo com perdas');

  let reply = null;
  for (let attempt = 0; attempt < 3 && !reply?.accepted; attempt++) {
    reply = await cluster.submit(1, gaParams(150)).catch((err) => ({ accepted: false, detail: err.message }));
    if (!reply.accepted) await sleep(1000);
  }
  assert.ok(reply.accepted, reply.detail);

  await cluster.waitFor((rows) => [1, 2, 3].every((id) => row(rows, id).jobState === 'done'), 120000, 'job concluído com perdas');
  const rows = await cluster.status();
  const dropped = rows.reduce((sum, r) => sum + (r.dropped ?? 0), 0);
  assert.ok(dropped > 0, 'a injeção deveria ter descartado mensagens');
  const result = cluster.result(reply.jobId);
  assert.equal(new Set(result.tour).size, 100, 'a rota final visita cada cidade uma vez');
  assert.ok([1, 2, 3].every((id) => row(rows, id).bestLength === result.bestLength), 'todos recebem o resultado final');
});
