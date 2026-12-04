// Thread de cálculo: o AG roda aqui, fora da thread principal. Assim a thread principal
// fica livre para atender o gRPC (heartbeats, eleição, migrações) mesmo durante uma época
// longa; sem isso o nó pararia de responder e seria considerado morto pelos outros.
import { parentPort } from 'node:worker_threads';
import { GeneticIsland } from './genetic.js';

let island = null;

parentPort.on('message', (msg) => {
  try {
    if (msg.type === 'init') {
      island = new GeneticIsland(msg.cities, msg.params, msg.seed);
      parentPort.postMessage({ id: msg.id, best: island.best() });
    } else if (msg.type === 'epoch') {
      const accepted = island.integrate(msg.immigrants);
      island.evolve(msg.generations);
      parentPort.postMessage({
        id: msg.id,
        accepted,
        generation: island.generation,
        best: island.best(),
        emigrants: island.top(msg.emigrants),
      });
    }
  } catch (err) {
    parentPort.postMessage({ id: msg.id, error: err.message });
  }
});
