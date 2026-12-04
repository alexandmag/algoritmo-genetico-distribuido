// Cluster de processos reais na mesma máquina, usado pelos testes de integração e pelo benchmark.
// Cada nó roda em seu próprio processo (node src/main.js), com portas e diretório temporários.
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomCities } from '../src/ga/tsp.js';
import { createClient, unary } from '../src/rpc.js';
import { CLIENT_META, clusterStatus } from './lib.js';

const MAIN = fileURLToPath(new URL('../src/main.js', import.meta.url));

export class LocalCluster {
  constructor(ids, { faults = null, timing = null } = {}) {
    this.dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ag-ilhas-'));
    const basePort = 52000 + Math.floor(Math.random() * 300) * 10;
    this.nodes = ids.map((id) => ({ id, host: '127.0.0.1', port: basePort + id }));
    this.config = path.join(this.dir, 'cluster.json');
    const config = { nodes: this.nodes };
    if (faults) config.faults = faults;
    if (timing) config.timing = timing;
    fs.writeFileSync(this.config, JSON.stringify(config));
    this.processes = new Map();
  }

  start(id) {
    const args = [MAIN, '--id', String(id), '--config', this.config];
    args.push('--logs', path.join(this.dir, 'logs'), '--results', path.join(this.dir, 'results'));
    const child = spawn(process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    const entry = { child, output: '', exited: new Promise((resolve) => child.on('exit', resolve)) };
    child.stdout.on('data', (chunk) => (entry.output += chunk));
    child.stderr.on('data', (chunk) => (entry.output += chunk));
    this.processes.set(id, entry);
  }

  startAll() {
    for (const n of this.nodes) this.start(n.id);
  }

  kill(id) {
    this.processes.get(id).child.kill('SIGKILL');
  }

  killAll() {
    for (const { child } of this.processes.values()) child.kill('SIGKILL');
  }

  // Encerra todos os processos e apaga o diretório temporário.
  async destroy() {
    this.killAll();
    await Promise.all([...this.processes.values()].map((p) => p.exited));
    fs.rmSync(this.dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
  }

  async submit(viaId, params, { cities = 100, seed = 5 } = {}) {
    const job = { jobId: '', seed, cities: randomCities(cities, seed), params };
    const client = createClient(`127.0.0.1:${this.nodes.find((n) => n.id === viaId).port}`);
    try {
      return await unary(client, 'SubmitJob', { meta: CLIENT_META, job }, 15000);
    } finally {
      client.close();
    }
  }

  resultPath(jobId) {
    return path.join(this.dir, 'results', `${jobId}.json`);
  }

  result(jobId) {
    return JSON.parse(fs.readFileSync(this.resultPath(jobId), 'utf8'));
  }

  // Eventos gravados por um nó (logs/node-<id>.jsonl).
  events(id) {
    const file = path.join(this.dir, 'logs', `node-${id}.jsonl`);
    if (!fs.existsSync(file)) return [];
    return fs
      .readFileSync(file, 'utf8')
      .split('\n')
      .filter((line) => line.trim())
      .flatMap((line) => {
        try {
          return [JSON.parse(line)];
        } catch {
          return [];
        }
      });
  }

  status() {
    return clusterStatus(this.nodes, 500);
  }

  async waitFor(predicate, timeoutMs, label, intervalMs = 300) {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const rows = await this.status();
      if (predicate(rows)) return rows;
      if (Date.now() > deadline) {
        const tails = [...this.processes].map(([id, p]) => `--- nó ${id}\n${p.output.split('\n').slice(-25).join('\n')}`);
        throw new Error(`tempo esgotado: ${label}\n${JSON.stringify(rows)}\n${tails.join('\n')}`);
      }
      await new Promise((resolve) => setTimeout(resolve, intervalMs));
    }
  }
}

// Parâmetros do AG usados nos testes.
export const gaParams = (epochs, population = 200) => ({
  population,
  generationsPerEpoch: 100,
  epochs,
  migrants: 4,
  mutationRate: 0.3,
  tournamentSize: 5,
  elitism: 2,
});

export const row = (rows, id) => rows.find((r) => r.id === id);
export const agree = (rows, ids, leader) => ids.every((id) => row(rows, id)?.up && row(rows, id).leaderId === leader);
