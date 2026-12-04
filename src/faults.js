// Injeção de falhas, usada nos testes e na demonstração: perde ou atrasa as mensagens que este
// nó envia. Simula dois tipos de perda:
//  - perda da requisição: o destino nunca recebe a mensagem;
//  - perda da resposta: o destino recebe e processa a mensagem, mas a resposta se perde. Quem
//    enviou não sabe disso e pode reenviar, por isso os handlers precisam ser idempotentes.
// Nos dois casos o remetente só percebe a perda quando o prazo (deadline) da chamada se esgota,
// como em uma rede real. Os heartbeats não passam por aqui, para não gerar suspeitas falsas.
export class FaultInjector {
  constructor({ dropRate = 0, dropReplyRate = 0, delayMs = 0, random = Math.random } = {}) {
    this.dropRate = Number(dropRate) || 0;
    this.dropReplyRate = Number(dropReplyRate) || 0;
    this.delayMs = Array.isArray(delayMs) ? delayMs.map(Number) : [Number(delayMs) || 0, Number(delayMs) || 0];
    this.random = random;
    this.dropped = 0;
  }

  get enabled() {
    return this.dropRate > 0 || this.dropReplyRate > 0 || this.delayMs[1] > 0;
  }

  describe() {
    const pct = (p) => `${Math.round(p * 100)}%`;
    const [min, max] = this.delayMs;
    return `perda da requisição ${pct(this.dropRate)}, perda da resposta ${pct(this.dropReplyRate)}, atraso ${min}-${max} ms`;
  }

  // Sorteia o destino de uma mensagem: atraso em ms e se ela se perde na ida ('request'),
  // na volta ('reply') ou não se perde (null).
  plan() {
    if (!this.enabled) return { delay: 0, drop: null };
    const [min, max] = this.delayMs;
    const delay = max > 0 ? min + this.random() * (max - min) : 0;
    let drop = null;
    if (this.random() < this.dropRate) drop = 'request';
    else if (this.random() < this.dropReplyRate) drop = 'reply';
    if (drop) this.dropped++;
    return { delay, drop };
  }
}

// Opções de linha de comando (--drop 0.2 --drop-reply 0.1 --delay 0-50) no formato do construtor.
export function faultOptions({ drop, dropReply, delay } = {}) {
  const options = {};
  if (drop !== undefined) options.dropRate = Number(drop);
  if (dropReply !== undefined) options.dropReplyRate = Number(dropReply);
  if (delay !== undefined) {
    const [min, max = min] = String(delay).split('-').map(Number);
    options.delayMs = [min, max];
  }
  return options;
}
