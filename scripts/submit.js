// Envia um job (instância aleatória do caixeiro viajante) a qualquer nó do cluster;
// quem não é líder repassa ao líder. Ex.: node scripts/submit.js --cities 150 --epochs 200 --wait
import { parseArgs } from 'node:util';
import { randomCities } from '../src/ga/tsp.js';
import { createClient, unary } from '../src/rpc.js';
import { CLIENT_META, clusterStatus, loadConfig } from './lib.js';

const { values } = parseArgs({
  options: {
    config: { type: 'string', default: 'cluster.json' },
    node: { type: 'string' }, // host:porta de um nó; sem isso, tenta os nós do cluster.json em ordem
    cities: { type: 'string', default: '150' },
    seed: { type: 'string', default: '42' },
    population: { type: 'string', default: '300' },
    generations: { type: 'string', default: '100' },
    epochs: { type: 'string', default: '200' },
    migrants: { type: 'string', default: '5' },
    mutation: { type: 'string', default: '0.3' },
    tournament: { type: 'string', default: '5' },
    elitism: { type: 'string', default: '2' },
    wait: { type: 'boolean', default: false }, // acompanha o job até o fim
  },
});

const config = loadConfig(values.config);
const seed = Number(values.seed);
const job = {
  jobId: '',
  cities: randomCities(Number(values.cities), seed),
  seed,
  params: {
    population: Number(values.population),
    generationsPerEpoch: Number(values.generations),
    epochs: Number(values.epochs),
    migrants: Number(values.migrants),
    mutationRate: Number(values.mutation),
    tournamentSize: Number(values.tournament),
    elitism: Number(values.elitism),
  },
};

const addresses = values.node ? [values.node] : config.nodes.map((n) => `${n.host}:${n.port}`);
let reply = null;
for (const address of addresses) {
  const client = createClient(address);
  try {
    reply = await unary(client, 'SubmitJob', { meta: CLIENT_META, job }, 10000);
    console.log(`enviado para ${address}`);
    break;
  } catch (err) {
    console.log(`${address} não respondeu (${err.details || err.message})`);
  } finally {
    client.close();
  }
}

if (!reply) {
  console.error('nenhum nó do cluster respondeu');
  process.exit(1);
}
if (!reply.accepted) {
  console.error(`job recusado: ${reply.detail}`);
  process.exit(1);
}
console.log(`job ${reply.jobId} aceito pelo líder (nó ${reply.leaderId}); ${reply.detail}`);

if (values.wait) {
  const started = Date.now();
  for (;;) {
    await new Promise((resolve) => setTimeout(resolve, 1000));
    const rows = (await clusterStatus(config.nodes)).filter((r) => r.up && r.jobId === reply.jobId);
    const done = rows.find((r) => r.jobState === 'done');
    if (done) {
      console.log(`concluído em ${((Date.now() - started) / 1000).toFixed(1)} s: melhor rota = ${done.bestLength.toFixed(1)}`);
      break;
    }
    console.log(rows.map((r) => `nó ${r.id}: época ${r.epoch} (${r.bestLength.toFixed(1)})`).join(' | ') || 'aguardando...');
  }
}
