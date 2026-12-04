import { Worker } from 'node:worker_threads';

// Lado da thread principal: transforma as mensagens trocadas com a thread de cálculo
// em chamadas que devolvem Promise.
export class GaWorker {
  constructor() {
    this.worker = new Worker(new URL('./worker.js', import.meta.url));
    this.nextId = 1;
    this.pending = new Map();
    this.worker.on('message', (msg) => {
      const request = this.pending.get(msg.id);
      if (!request) return;
      this.pending.delete(msg.id);
      if (msg.error) request.reject(new Error(msg.error));
      else request.resolve(msg);
    });
    this.worker.on('error', (err) => this.failAll(err));
    this.worker.on('exit', () => this.failAll(new Error('thread de cálculo encerrada')));
  }

  init(cities, params, seed) {
    return this.request({ type: 'init', cities, params, seed });
  }

  runEpoch(generations, immigrants, emigrants) {
    return this.request({ type: 'epoch', generations, immigrants, emigrants });
  }

  terminate() {
    return this.worker.terminate();
  }

  request(payload) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.worker.postMessage({ ...payload, id });
    });
  }

  failAll(err) {
    for (const request of this.pending.values()) request.reject(err);
    this.pending.clear();
  }
}
