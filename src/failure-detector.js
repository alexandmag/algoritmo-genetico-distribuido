// Detector de falhas por heartbeat: a cada intervalo envia Ping a todos os outros nós.
// Um nó passa a ser considerado morto após `maxMisses` falhas seguidas e volta a ser
// considerado vivo na primeira resposta (ou ao recebermos qualquer mensagem dele).
// Os heartbeats ficam fora do relógio de Lamport: não mudam o estado da aplicação e,
// como são enviados o tempo todo, inundariam o log de eventos.
export class FailureDetector {
  constructor({ peerIds, ping, intervalMs, timeoutMs, maxMisses, onUp, onDown, onJobChange, onRound = () => {} }) {
    this.peerIds = peerIds;
    this.ping = ping;
    this.intervalMs = intervalMs;
    this.timeoutMs = timeoutMs;
    this.maxMisses = maxMisses;
    this.onUp = onUp;
    this.onDown = onDown;
    this.onJobChange = onJobChange;
    this.onRound = onRound; // chamado ao fim de cada rodada (o líder usa para reintegração e réplicas)
    this.peers = new Map(peerIds.map((id) => [id, { alive: false, misses: 0, jobId: '' }]));
    this.timer = null;
    this.busy = false;
  }

  start() {
    this.timer = setInterval(() => this.round(), this.intervalMs);
    this.round();
  }

  stop() {
    clearInterval(this.timer);
  }

  async round() {
    if (this.busy) return;
    this.busy = true;
    try {
      await Promise.all(this.peerIds.map((id) => this.check(id)));
    } finally {
      this.busy = false;
    }
    this.onRound();
  }

  async check(id) {
    let pong = null;
    try {
      pong = await this.ping(id, this.timeoutMs);
    } catch {
      pong = null;
    }
    const peer = this.peers.get(id);
    if (!pong) {
      peer.misses++;
      if (peer.alive && peer.misses >= this.maxMisses) {
        peer.alive = false;
        this.onDown(id);
      }
      return;
    }
    this.markAlive(id);
    if (pong.jobId !== peer.jobId) {
      const previous = peer.jobId;
      peer.jobId = pong.jobId;
      this.onJobChange(id, previous, pong.jobId);
    }
  }

  markAlive(id) {
    const peer = this.peers.get(id);
    if (!peer) return;
    peer.misses = 0;
    if (!peer.alive) {
      peer.alive = true;
      this.onUp(id);
    }
  }

  isAlive(id) {
    return this.peers.get(id)?.alive ?? false;
  }

  alivePeers() {
    return this.peerIds.filter((id) => this.isAlive(id));
  }

  // Job que o nó informou no último Pong ("" se nenhum).
  jobOf(id) {
    return this.peers.get(id)?.jobId ?? '';
  }
}
