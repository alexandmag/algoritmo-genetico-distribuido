import fs from 'node:fs';
import path from 'node:path';

// Registra cada evento com sua marca de Lamport em <dir>/node-<id>.jsonl.
// O script merge-logs junta os arquivos de todos os nós e os ordena por (lamport, nó).
// Eventos marcados como quiet vão só para o arquivo, para não poluir o terminal.
export class EventLog {
  constructor(nodeId, dir) {
    this.nodeId = nodeId;
    this.path = path.join(dir, `node-${nodeId}.jsonl`);
    fs.mkdirSync(dir, { recursive: true });
    this.file = fs.createWriteStream(this.path, { flags: 'a' });
  }

  // Última marca de Lamport gravada por este nó. Ao reiniciar, o nó continua dali:
  // o relógio de um processo nunca pode voltar atrás.
  lastLamport() {
    if (!fs.existsSync(this.path)) return 0;
    const lines = fs.readFileSync(this.path, 'utf8').trimEnd().split('\n');
    for (let i = lines.length - 1; i >= 0; i--) {
      try {
        return JSON.parse(lines[i]).lamport ?? 0;
      } catch {
        // linha incompleta (o processo foi encerrado no meio da escrita): tenta a anterior
      }
    }
    return 0;
  }

  event(lamport, type, text, data = {}, { quiet = false } = {}) {
    const entry = { lamport, node: this.nodeId, wall: new Date().toISOString(), type, text, ...data };
    this.file.write(JSON.stringify(entry) + '\n');
    if (!quiet) console.log(`[L=${String(lamport).padStart(5)}] [nó ${this.nodeId}] ${text}`);
  }

  // Mensagens fora do relógio lógico (ex.: detector de falhas, erros de rede).
  info(text) {
    console.log(`[L=  -  ] [nó ${this.nodeId}] ${text}`);
  }

  close() {
    this.file.end();
  }
}
