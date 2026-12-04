// Junta os logs de todos os nós e ordena os eventos pelo relógio de Lamport, com desempate
// pelo ID do nó: uma ordem total coerente com a relação aconteceu-antes.
// Uso: node scripts/merge-logs.js [--dir logs] [--all] [--out trace.txt]
// Sem --all, mostra só eleição, liderança e ciclo de vida do job (sem migrações e progresso).
import fs from 'node:fs';
import path from 'node:path';
import { parseArgs } from 'node:util';

const { values } = parseArgs({
  options: {
    dir: { type: 'string', default: 'logs' },
    all: { type: 'boolean', default: false },
    out: { type: 'string' },
  },
});

const PROTOCOL =
  /^(election\.|leader\.|island\.(start|ring|finished)$|job\.(launch|adopt|rejoin|member-lost|done|stop)$|(send|recv)\.(Election|Coordinator|SubmitJob|StartJob|SyncJob|StopJob)$)/;

const events = [];
for (const file of fs.readdirSync(values.dir).filter((f) => /^node-\d+\.jsonl$/.test(f))) {
  for (const line of fs.readFileSync(path.join(values.dir, file), 'utf8').split('\n')) {
    if (!line.trim()) continue;
    try {
      events.push(JSON.parse(line));
    } catch {
      // linha incompleta: o nó foi encerrado no meio da escrita
    }
  }
}
events.sort((a, b) => a.lamport - b.lamport || a.node - b.node);

const lines = events
  .filter((e) => values.all || PROTOCOL.test(e.type))
  .map((e) => `L=${String(e.lamport).padStart(5)}  ${clockTime(e.wall)}  nó ${e.node}  ${e.text}`);

if (values.out) {
  fs.writeFileSync(values.out, lines.join('\n') + '\n');
  console.log(`${lines.length} eventos gravados em ${values.out}`);
} else {
  console.log(lines.join('\n'));
}

// Hora física local do evento (só para comparação: a ordem vem do relógio lógico).
function clockTime(iso) {
  const t = new Date(iso);
  const pad = (n, size = 2) => String(n).padStart(size, '0');
  return `${pad(t.getHours())}:${pad(t.getMinutes())}:${pad(t.getSeconds())}.${pad(t.getMilliseconds(), 3)}`;
}
