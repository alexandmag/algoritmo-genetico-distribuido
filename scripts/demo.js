// Demonstração automática (plano B da apresentação): sobe 3 nós, envia um job, derruba o líder no
// meio do job, religa o nó e mostra o estado do cluster e o trace global ordenado por Lamport.
// Uso: node scripts/demo.js [--epochs 250] [--cities 150] [--drop 0.1]
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { faultOptions } from '../src/faults.js';
import { LocalCluster, agree, gaParams, row } from './local-cluster.js';
import { printStatus } from './lib.js';

const { values } = parseArgs({
  options: {
    epochs: { type: 'string', default: '250' },
    cities: { type: 'string', default: '150' },
    drop: { type: 'string' },
    'drop-reply': { type: 'string' },
    delay: { type: 'string' },
  },
});
const faults = faultOptions({ drop: values.drop, dropReply: values['drop-reply'], delay: values.delay });
const cluster = new LocalCluster([1, 2, 3], { faults: Object.keys(faults).length ? faults : null });
const step = (text) => console.log(`\n\x1b[1m== ${text}\x1b[0m`);
const show = async () => printStatus(await cluster.status());

try {
  step('subindo os nós 1, 2 e 3 (cada um em seu processo)');
  cluster.startAll();
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3), 30000, 'eleição');
  await show();

  step(`enviando um job ao nó 1 (${values.cities} cidades, ${values.epochs} épocas); ele repassa ao líder`);
  const reply = await cluster.submit(1, { ...gaParams(Number(values.epochs), 300), migrants: 5 }, { cities: Number(values.cities), seed: 42 });
  console.log(`job ${reply.jobId} aceito pelo nó ${reply.leaderId}: ${reply.detail}`);
  await cluster.waitFor((rows) => [1, 2].every((id) => row(rows, id).replicaVersion > 0) && row(rows, 3).epoch >= 40, 60000, 'job avançando');
  await show();

  step('derrubando o líder (nó 3) no meio do job');
  cluster.kill(3);
  await cluster.waitFor((rows) => agree(rows, [1, 2], 2), 30000, 'nova eleição');
  console.log('o nó 2 venceu a eleição e continuou o job a partir da réplica:');
  await show();

  step('religando o nó 3: ele retoma a liderança, recebe o estado (SyncJob) e ganha uma ilha nova');
  cluster.start(3);
  await cluster.waitFor((rows) => agree(rows, [1, 2, 3], 3) && row(rows, 3).epoch > 0, 30000, 'nó 3 reintegrado');
  await show();

  step('aguardando o fim do job');
  await cluster.waitFor((rows) => [1, 2, 3].every((id) => row(rows, id).jobState === 'done'), 180000, 'fim do job');
  await show();
  const result = cluster.result(reply.jobId);
  console.log(`melhor rota: ${result.bestLength.toFixed(1)} em ${result.seconds.toFixed(1)} s (líder no fim: nó ${result.leader})`);

  step('trace global ordenado por (Lamport, nó)');
  const merge = path.join(path.dirname(new URL(import.meta.url).pathname.replace(/^\/(\w:)/, '$1')), 'merge-logs.js');
  spawnSync(process.execPath, [merge, '--dir', path.join(cluster.dir, 'logs')], { stdio: 'inherit' });
} finally {
  await cluster.destroy();
}
