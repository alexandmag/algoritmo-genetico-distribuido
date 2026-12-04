// Inicia um nó do cluster: node src/main.js --id 1 [--config cluster.json]
// Injeção de falhas (testes): --drop 0.2 (perda da requisição), --drop-reply 0.1 (perda da
// resposta), --delay 0-50 (atraso em ms). Também pode vir da chave "faults" do cluster.json.
import fs from 'node:fs';
import { parseArgs } from 'node:util';
import { faultOptions } from './faults.js';
import { ClusterNode } from './node.js';

const { values } = parseArgs({
  options: {
    id: { type: 'string' },
    config: { type: 'string', default: 'cluster.json' },
    logs: { type: 'string', default: 'logs' },
    results: { type: 'string', default: 'results' },
    drop: { type: 'string' },
    'drop-reply': { type: 'string' },
    delay: { type: 'string' },
  },
});

const id = Number(values.id);
if (!Number.isInteger(id) || id < 1) {
  console.error('uso: node src/main.js --id <número do nó, >= 1> [--config cluster.json]');
  process.exit(1);
}

const config = JSON.parse(fs.readFileSync(values.config, 'utf8'));
const node = new ClusterNode({
  id,
  nodes: config.nodes,
  timing: config.timing,
  faults: { ...config.faults, ...faultOptions({ drop: values.drop, dropReply: values['drop-reply'], delay: values.delay }) },
  logDir: values.logs,
  resultsDir: values.results,
});

await node.start();

const shutdown = async () => {
  await node.stop();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
