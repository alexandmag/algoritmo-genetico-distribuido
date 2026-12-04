// Sobe todos os nós do cluster.json nesta máquina, cada um em seu próprio processo, e aceita
// comandos para a demonstração:
//   kill <id>     encerra o processo do nó à força (simula uma queda)
//   start <id>    sobe o nó de novo
//   status        mostra o estado de cada nó
//   submit [...]  envia um job (mesmas opções de scripts/submit.js)
//   logs [--all]  mostra os eventos de todos os nós em ordem de Lamport
//   quit          encerra tudo
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import readline from 'node:readline';
import { parseArgs } from 'node:util';
import { clusterStatus, loadConfig, printStatus } from './lib.js';

const { values } = parseArgs({
  options: {
    config: { type: 'string', default: 'cluster.json' },
    'keep-logs': { type: 'boolean', default: false },
    // Injeção de falhas repassada a todos os nós (ex.: --drop 0.2 --drop-reply 0.1 --delay 0-50)
    drop: { type: 'string' },
    'drop-reply': { type: 'string' },
    delay: { type: 'string' },
  },
});
const config = loadConfig(values.config);
const faultArgs = ['drop', 'drop-reply', 'delay'].flatMap((name) => (values[name] ? [`--${name}`, values[name]] : []));
const HELP = 'comandos: kill <id> | start <id> | status | submit [opções] | logs [--all] | quit';
const COLORS = [36, 33, 35, 32, 34, 31];
const processes = new Map();

if (!values['keep-logs']) fs.rmSync('logs', { recursive: true, force: true });

function startNode(id) {
  if (!config.nodes.some((n) => n.id === id)) return console.log(`o nó ${id} não existe em ${values.config}`);
  if (processes.has(id)) return console.log(`o nó ${id} já está rodando`);
  const child = spawn(process.execPath, ['src/main.js', '--id', String(id), '--config', values.config, ...faultArgs], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  processes.set(id, child);
  const color = COLORS[(id - 1) % COLORS.length];
  for (const stream of [child.stdout, child.stderr]) {
    readline.createInterface({ input: stream }).on('line', (line) => console.log(`\x1b[${color}m${line}\x1b[0m`));
  }
  child.on('exit', (code, signal) => {
    processes.delete(id);
    console.log(`\x1b[${color}m[nó ${id}] processo encerrado (${signal ?? `código ${code}`})\x1b[0m`);
  });
}

function killNode(id) {
  const child = processes.get(id);
  if (!child) return console.log(`o nó ${id} não está rodando`);
  child.kill('SIGKILL');
}

function runScript(args) {
  return new Promise((resolve) => {
    spawn(process.execPath, args, { stdio: 'inherit' }).on('exit', resolve);
  });
}

function shutdown() {
  for (const child of processes.values()) child.kill('SIGKILL');
  process.exit(0);
}

for (const n of config.nodes) startNode(n.id);
console.log(HELP);

readline.createInterface({ input: process.stdin }).on('line', async (line) => {
  const [command, ...args] = line.trim().split(/\s+/);
  switch (command) {
    case 'kill':
      killNode(Number(args[0]));
      break;
    case 'start':
      startNode(Number(args[0]));
      break;
    case 'status':
      printStatus(await clusterStatus(config.nodes));
      break;
    case 'submit':
      await runScript(['scripts/submit.js', '--config', values.config, ...args]);
      break;
    case 'logs':
      await runScript(['scripts/merge-logs.js', ...args]);
      break;
    case 'quit':
    case 'exit':
      shutdown();
      break;
    case '':
      break;
    default:
      console.log(HELP);
  }
});
process.on('SIGINT', shutdown);
