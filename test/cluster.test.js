// Testes de integração: 3 processos reais na mesma máquina, falando gRPC entre si.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LocalCluster, agree, gaParams as params, row } from '../scripts/local-cluster.js';

test('elege o maior ID, sobrevive à queda do líder no meio do job e o nó volta como líder', { timeout: 120000 }, async (t) => {
  const cluster = new LocalCluster([1, 2, 3]);
  t.after(() => cluster.destroy());
  cluster.startAll();
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 20000, 'todos reconhecem o nó 3 como líder');

  // Longo o bastante (~6 s) para as ilhas ainda estarem rodando quando o novo líder assumir.
  const reply = await cluster.submit(1, params(200)); // nó 1 não é líder: deve repassar ao 3
  assert.ok(reply.accepted, reply.detail);
  assert.equal(reply.leaderId, 3);

  await cluster.waitFor(
    (rows) => rows.filter((r) => r.up && r.jobId === reply.jobId && r.epoch >= 5).length === 3,
    30000,
    'as três ilhas avançando',
  );
  cluster.kill(3); // queda do líder

  const afterFailover = await cluster.waitFor((rows) => agree(rows, [1, 2], 2), 20000, 'nó 2 eleito após a queda do 3');
  assert.ok(
    [1, 2].some((id) => row(afterFailover, id).jobState === 'running'),
    'o novo líder deveria assumir com o job ainda em andamento',
  );
  await cluster.waitFor((rows) => [1, 2].every((id) => row(rows, id).jobState === 'done'), 90000, 'job concluído');

  const result = cluster.result(reply.jobId);
  assert.equal(result.leader, 2);
  assert.deepEqual(result.members, [1, 2, 3]);
  assert.equal(result.tour.length, 100);

  cluster.start(3);
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 20000, 'nó 3 volta e retoma a liderança');
});

test('nó de ID maior que volta no meio do job vira líder, recebe o estado (SyncJob) e ganha uma ilha', { timeout: 120000 }, async (t) => {
  const cluster = new LocalCluster([1, 2, 3]);
  t.after(() => cluster.destroy());
  cluster.startAll();
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 20000, 'nó 3 líder');

  const reply = await cluster.submit(2, params(350));
  assert.ok(reply.accepted, reply.detail);
  await cluster.waitFor((rows) => rows.filter((r) => r.up && r.epoch >= 5).length === 3, 30000, 'ilhas avançando');

  cluster.kill(3);
  await cluster.waitFor((rows) => agree(rows, [1, 2], 2), 20000, 'nó 2 eleito');
  cluster.start(3); // volta sem saber do job
  const back = await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 20000, 'nó 3 retoma a liderança');
  assert.ok([1, 2].some((id) => row(back, id).jobState === 'running'), 'o job deveria estar em andamento');

  // O nó 3 assumiu sem ilha: o coordenador o reintegra ao job a partir da época atual.
  await cluster.waitFor(
    (rows) => row(rows, 3).jobId === reply.jobId && row(rows, 3).epoch > 0,
    20000,
    'nó 3 reintegrado com uma ilha nova',
  );
  await cluster.waitFor((rows) => [1, 2, 3].every((id) => row(rows, id).jobState === 'done'), 90000, 'job concluído');
  const result = cluster.result(reply.jobId);
  assert.equal(result.leader, 3);
  assert.deepEqual(result.members, [1, 2, 3]);
  assert.ok(result.islands['3'].finished, 'a ilha reintegrada do nó 3 deveria ter terminado');
});
