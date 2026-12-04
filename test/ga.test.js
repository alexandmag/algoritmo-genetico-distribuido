import { test } from 'node:test';
import assert from 'node:assert/strict';
import { GeneticIsland, invertSegment, orderCrossover, randomTour } from '../src/ga/genetic.js';
import { isValidTour, mulberry32, randomCities } from '../src/ga/tsp.js';
import { GaWorker } from '../src/ga/worker-client.js';

const params = {
  population: 100,
  generationsPerEpoch: 20,
  epochs: 5,
  migrants: 3,
  mutationRate: 0.3,
  tournamentSize: 4,
  elitism: 2,
};

test('cruzamento OX e mutação por inversão sempre geram rotas válidas', () => {
  const rng = mulberry32(1);
  for (let k = 0; k < 500; k++) {
    const child = orderCrossover(randomTour(30, rng), randomTour(30, rng), rng);
    assert.ok(isValidTour(child, 30));
    invertSegment(child, rng);
    assert.ok(isValidTour(child, 30));
  }
});

test('a ilha encurta a melhor rota ao longo das gerações', () => {
  const island = new GeneticIsland(randomCities(40, 3), params, 7);
  const before = island.best().length;
  island.evolve(150);
  assert.ok(island.best().length < before * 0.7, `${island.best().length} vs ${before}`);
});

test('imigrantes inválidos são descartados e o comprimento é recalculado', () => {
  const island = new GeneticIsland(randomCities(20, 5), params, 9);
  const good = { tour: randomTour(20, mulberry32(2)), length: 0.001 };
  const bad = [
    { tour: [0, 1, 2], length: 1 },
    { tour: Array(20).fill(0), length: 1 },
  ];
  assert.equal(island.integrate([...bad, good]), 1);
  const stored = island.population.find((ind) => ind.tour.join() === good.tour.join());
  assert.ok(stored && stored.length > 1, 'comprimento informado pelo remetente não deve ser aceito');
});

test('a thread de cálculo executa épocas e devolve emigrantes', async () => {
  const worker = new GaWorker();
  try {
    const first = await worker.init(randomCities(30, 1), params, 4);
    const epoch = await worker.runEpoch(20, [], 3);
    assert.equal(epoch.generation, 20);
    assert.equal(epoch.emigrants.length, 3);
    assert.ok(epoch.best.length <= first.best.length);
  } finally {
    await worker.terminate();
  }
});
