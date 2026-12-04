// Relógio lógico de Lamport.
// Regras:
//   1. antes de cada evento local ou envio de mensagem: relógio = relógio + 1;
//   2. ao receber uma mensagem com marca t: relógio = max(relógio, t) + 1.
// Garantia: se o evento a aconteceu-antes de b (a -> b), então L(a) < L(b).
// Ordenar os eventos por (L, id do nó) dá uma ordem total coerente com a causalidade.
export class LamportClock {
  constructor() {
    this.time = 0;
  }

  tick() {
    this.time += 1;
    return this.time;
  }

  receive(remoteTime) {
    this.time = Math.max(this.time, Number(remoteTime) || 0) + 1;
    return this.time;
  }

  now() {
    return this.time;
  }
}
