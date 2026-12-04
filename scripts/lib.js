import fs from 'node:fs';
import { createClient, unary } from '../src/rpc.js';

// O cliente (scripts) não participa do relógio lógico: envia sempre senderId 0 e lamport 0.
export const CLIENT_META = { senderId: 0, lamport: 0 };

export function loadConfig(file = 'cluster.json') {
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

export async function clusterStatus(nodes, timeoutMs = 800) {
  return Promise.all(
    nodes.map(async (n) => {
      const client = createClient(`${n.host}:${n.port}`);
      try {
        return { id: n.id, up: true, ...(await unary(client, 'GetStatus', { meta: CLIENT_META }, timeoutMs)) };
      } catch {
        return { id: n.id, up: false };
      } finally {
        client.close();
      }
    }),
  );
}

export function printStatus(rows) {
  const header = ['nó', 'situação', 'papel', 'líder', 'job', 'estado', 'época', 'melhor local', 'estado do líder', 'vê vivos'];
  const showDrops = rows.some((r) => r.up && r.dropped > 0);
  if (showDrops) header.push('msgs perdidas');
  const lines = [header];
  for (const r of rows) {
    if (!r.up) {
      lines.push([String(r.id), 'fora do ar', ...header.slice(2).map(() => '')]);
      continue;
    }
    // Líder: estado primário do job. Seguidores: cópia (réplica) mais nova que receberam.
    const copy = r.replicaVersion ? `${r.role === 'líder' ? 'primário' : 'réplica'} v${r.replicaVersion} (${r.replicaBest ? r.replicaBest.toFixed(1) : '-'})` : '-';
    const line = [
      String(r.id),
      'no ar',
      r.role,
      r.leaderId ? String(r.leaderId) : '?',
      r.jobId || '-',
      r.jobState,
      String(r.epoch),
      r.bestLength ? r.bestLength.toFixed(1) : '-',
      copy,
      r.alivePeers.join(',') || '-',
    ];
    if (showDrops) line.push(String(r.dropped));
    lines.push(line);
  }
  const widths = lines[0].map((_, col) => Math.max(...lines.map((line) => line[col].length)));
  for (const line of lines) console.log(line.map((cell, col) => cell.padEnd(widths[col])).join('  '));
}
