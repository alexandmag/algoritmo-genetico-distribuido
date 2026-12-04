// Análise de desempenho: AG em uma única máquina (uma ilha só, sem cluster) x cluster com N nós.
//
// Modo strong (padrão): mesmo esforço total. A população total P é dividida entre as N ilhas e
// todas fazem o mesmo número de gerações, então o número de rotas avaliadas é o mesmo em todas
// as configurações. Mede o tempo do job e a melhor rota encontrada.
// Modo weak: cada ilha tem a população P inteira; mais nós = mais busca no mesmo tempo.
//
// Uso: node scripts/bench.js [--mode strong|weak] [--nodes 1,2,4,8] [--repeats 3] [--cities 200]
//        [--population 1200] [--generations 100] [--epochs 50] [--out results/bench]
//        [--drop 0.2 --drop-reply 0.1 --delay 0-30]   (injeção de falhas nos nós do cluster)
import fs from 'node:fs';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { parseArgs } from 'node:util';
import { faultOptions } from '../src/faults.js';
import { GaWorker } from '../src/ga/worker-client.js';
import { randomCities } from '../src/ga/tsp.js';
import { LocalCluster, agree, row } from './local-cluster.js';

const { values } = parseArgs({
  options: {
    mode: { type: 'string', default: 'strong' },
    nodes: { type: 'string', default: '1,2,4,8' },
    repeats: { type: 'string', default: '3' },
    cities: { type: 'string', default: '200' },
    population: { type: 'string', default: '1200' },
    generations: { type: 'string', default: '100' },
    epochs: { type: 'string', default: '50' },
    out: { type: 'string', default: 'results/bench' },
    drop: { type: 'string' },
    'drop-reply': { type: 'string' },
    delay: { type: 'string' },
  },
});
const faults = faultOptions({ drop: values.drop, dropReply: values['drop-reply'], delay: values.delay });
const withFaults = Object.keys(faults).length > 0;

const mode = values.mode;
const nodeCounts = values.nodes.split(',').map(Number);
const repeats = Number(values.repeats);
const cityCount = Number(values.cities);
const totalPopulation = Number(values.population);
const baseParams = {
  generationsPerEpoch: Number(values.generations),
  epochs: Number(values.epochs),
  migrants: 5,
  mutationRate: 0.3,
  tournamentSize: 5,
  elitism: 2,
};
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Uma máquina, uma ilha: o mesmo código do AG, na mesma thread de cálculo, sem gRPC nem migração.
async function runSingle(seed, population) {
  const cities = randomCities(cityCount, seed);
  const params = { ...baseParams, population };
  const worker = new GaWorker();
  const started = performance.now();
  try {
    let { best } = await worker.init(cities, params, (seed + 7919) >>> 0);
    for (let epoch = 0; epoch < params.epochs; epoch++) {
      ({ best } = await worker.runEpoch(params.generationsPerEpoch, [], 0));
    }
    return { seconds: (performance.now() - started) / 1000, best: best.length };
  } finally {
    await worker.terminate();
  }
}

// Cluster local com n processos; o job vai direto ao líder (nó n, o de maior ID).
async function runCluster(n, seed, population) {
  const ids = Array.from({ length: n }, (_, i) => i + 1);
  const cluster = new LocalCluster(ids, { faults: withFaults ? faults : null });
  try {
    cluster.startAll();
    await cluster.waitFor((rows) => agree(rows, ids, n) && row(rows, n).alivePeers.length === n - 1, 60000, `cluster de ${n} nós`, 200);
    let reply = null;
    for (let attempt = 0; attempt < 3 && !reply?.accepted; attempt++) {
      reply = await cluster.submit(n, { ...baseParams, population }, { cities: cityCount, seed }).catch((err) => ({ detail: err.message }));
      if (!reply.accepted) await sleep(1000);
    }
    if (!reply.accepted) throw new Error(`job recusado: ${reply.detail}`);
    const deadline = Date.now() + 600000;
    while (!fs.existsSync(cluster.resultPath(reply.jobId))) {
      if (Date.now() > deadline) throw new Error(`job ${reply.jobId} não terminou`);
      await sleep(100);
    }
    await sleep(100); // o arquivo é gravado de uma vez, mas damos folga para o fechamento
    const result = cluster.result(reply.jobId);
    if (result.members.length !== n) throw new Error(`esperava ${n} ilhas, o job teve ${result.members.length}`);
    const dropped = (await cluster.status()).reduce((sum, r) => sum + (r.dropped ?? 0), 0);
    return { seconds: result.seconds, best: result.bestLength, dropped };
  } finally {
    await cluster.destroy();
  }
}

const perIsland = (n) => (mode === 'strong' ? Math.round(totalPopulation / n) : totalPopulation);
const rows = [];
fs.mkdirSync(values.out, { recursive: true });
const stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
const csvFile = path.join(values.out, `bench-${mode}-${stamp}.csv`);
fs.writeFileSync(csvFile, 'mode,config,nodes,seed,population_per_island,total_population,seconds,best_length,dropped\n');

console.log(
  `modo ${mode}: ${cityCount} cidades, população ${mode === 'strong' ? `total ${totalPopulation}` : `${totalPopulation} por ilha`}, ` +
    `${baseParams.epochs} épocas x ${baseParams.generationsPerEpoch} gerações, ${repeats} repetições` +
    (withFaults ? `; falhas injetadas: ${JSON.stringify(faults)}` : ''),
);
for (let r = 0; r < repeats; r++) {
  const seed = 100 + r;
  const configs = [{ config: 'uma máquina', nodes: 0 }, ...nodeCounts.map((n) => ({ config: `${n} nó(s)`, nodes: n }))];
  for (const { config, nodes } of configs) {
    const population = nodes === 0 ? totalPopulation : perIsland(nodes);
    const run = nodes === 0 ? await runSingle(seed, population) : await runCluster(nodes, seed, population);
    const islands = Math.max(nodes, 1);
    const entry = { mode, config, nodes, seed, population, total: population * islands, dropped: 0, ...run };
    rows.push(entry);
    fs.appendFileSync(csvFile, `${mode},${config},${nodes},${seed},${population},${entry.total},${run.seconds.toFixed(3)},${run.best.toFixed(2)},${entry.dropped}\n`);
    const lost = withFaults && nodes ? ` | ${entry.dropped} mensagens perdidas` : '';
    console.log(`semente ${seed} | ${config.padEnd(11)} | ${population} por ilha | ${run.seconds.toFixed(2)} s | melhor ${run.best.toFixed(1)}${lost}`);
  }
}

// Cada semente gera uma instância diferente, então a qualidade é comparada dentro da mesma
// semente: diferença percentual da melhor rota em relação à execução em uma máquina.
const singleBySeed = new Map(rows.filter((r) => r.nodes === 0).map((r) => [r.seed, r]));
for (const r of rows) {
  const base = singleBySeed.get(r.seed);
  r.speedup = base.seconds / r.seconds;
  r.bestVsSingle = (r.best / base.best - 1) * 100; // negativo = rota menor (melhor)
}

// Médias por configuração, aceleração (speedup) e eficiência em relação à execução em uma máquina.
const mean = (xs) => xs.reduce((a, b) => a + b, 0) / xs.length;
const groups = [0, ...nodeCounts].map((nodes) => {
  const runs = rows.filter((r) => r.nodes === nodes);
  return {
    config: runs[0].config,
    nodes,
    populationPerIsland: runs[0].population,
    seconds: mean(runs.map((r) => r.seconds)),
    secondsMin: Math.min(...runs.map((r) => r.seconds)),
    secondsMax: Math.max(...runs.map((r) => r.seconds)),
    best: mean(runs.map((r) => r.best)),
    bestVsSingle: mean(runs.map((r) => r.bestVsSingle)),
    bestVsSingleMin: Math.min(...runs.map((r) => r.bestVsSingle)),
    bestVsSingleMax: Math.max(...runs.map((r) => r.bestVsSingle)),
    dropped: mean(runs.map((r) => r.dropped)),
  };
});
const single = groups[0];
for (const g of groups) {
  g.speedup = single.seconds / g.seconds;
  g.efficiency = g.nodes ? g.speedup / g.nodes : 1;
}
const summary = {
  mode,
  cities: cityCount,
  population: totalPopulation,
  params: baseParams,
  faults: withFaults ? faults : null,
  repeats,
  seeds: [...new Set(rows.map((r) => r.seed))],
  machine: { cpus: (await import('node:os')).cpus().length, cpu: (await import('node:os')).cpus()[0]?.model.trim(), node: process.version },
  groups,
  runs: rows,
};
const jsonFile = path.join(values.out, `bench-${mode}-${stamp}.json`);
fs.writeFileSync(jsonFile, JSON.stringify(summary, null, 2));

console.log('\nconfiguração   pop/ilha  tempo médio (s)  speedup  eficiência  melhor rota média  vs. uma máquina');
for (const g of groups) {
  console.log(
    `${g.config.padEnd(13)}  ${String(g.populationPerIsland).padStart(8)}  ${g.seconds.toFixed(2).padStart(15)}  ` +
      `${g.speedup.toFixed(2).padStart(7)}  ${(g.efficiency * 100).toFixed(0).padStart(9)}%  ${g.best.toFixed(1).padStart(17)}  ` +
      `${(g.bestVsSingle >= 0 ? '+' : '') + g.bestVsSingle.toFixed(1)}%`,
  );
}
console.log(`\nresultados em ${csvFile} e ${jsonFile}`);
