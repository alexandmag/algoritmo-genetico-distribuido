// Eleição de líder pelo algoritmo do valentão (Bully), de Garcia-Molina (1982):
// vence o nó vivo de maior ID.
//   1. Quem inicia envia ELECTION a todos os nós de ID maior que o seu.
//   2. Se nenhum responder dentro do prazo, ele vence e anuncia COORDINATOR a todos.
//   3. Se algum responder OK, ele desiste e aguarda o COORDINATOR; se o anúncio não
//      chegar no prazo (o nó maior pode ter caído no meio), recomeça a eleição.
//   4. Quem recebe ELECTION de um nó menor responde OK e inicia a sua própria eleição.
export class BullyElection {
  constructor({ node, peerIds, electionTimeoutMs, coordinatorTimeoutMs }) {
    this.node = node;
    this.id = node.id;
    this.peerIds = peerIds;
    this.electionTimeoutMs = electionTimeoutMs;
    this.coordinatorTimeoutMs = coordinatorTimeoutMs;
    this.leaderId = null;
    this.running = false;
    this.waitTimer = null;
  }

  async start(reason) {
    if (this.running) return;
    this.running = true;
    clearTimeout(this.waitTimer);
    this.node.local('election.start', `inicia eleição (${reason})`, { reason });

    const higher = this.peerIds.filter((id) => id > this.id);
    const replies = await Promise.allSettled(
      higher.map((id) => this.node.call(id, 'Election', {}, this.electionTimeoutMs)),
    );
    if (!this.running) return; // um COORDINATOR chegou enquanto esperávamos as respostas

    const answered = higher.filter((_, i) => replies[i].status === 'fulfilled' && replies[i].value.alive);
    if (answered.length === 0) {
      await this.becomeLeader();
      return;
    }
    this.node.local('election.yield', `nós maiores responderam OK (${answered.join(', ')}); aguardando COORDINATOR`, {
      answered,
    });
    this.waitTimer = setTimeout(() => {
      if (!this.running) return;
      this.running = false;
      this.start('COORDINATOR não chegou no prazo');
    }, this.coordinatorTimeoutMs);
  }

  async becomeLeader() {
    this.running = false;
    this.node.local('election.won', 'venceu a eleição; anunciando COORDINATOR a todos', {});
    this.setLeader(this.id);
    await Promise.allSettled(
      this.peerIds.map((id) => this.node.call(id, 'Coordinator', { leaderId: this.id }, this.electionTimeoutMs)),
    );
  }

  // ELECTION recebida de um nó de ID menor: responde OK e passa a disputar a eleição.
  onElection(fromId) {
    setImmediate(() => this.start(`ELECTION recebida do nó ${fromId}`));
    return { alive: true };
  }

  onCoordinator(leaderId) {
    if (leaderId < this.id) {
      // Um nó menor se declarou líder enquanto este, maior, está vivo (ex.: este nó acabou
      // de voltar ou ficou inacessível por um momento): o valentão retoma a liderança.
      setImmediate(() => this.start(`COORDINATOR do nó ${leaderId}, que tem ID menor`));
      return;
    }
    clearTimeout(this.waitTimer);
    this.running = false;
    this.setLeader(leaderId);
  }

  // Chamado quando o detector de falhas percebe que o líder parou de responder.
  leaderFailed() {
    this.node.local('leader.failed', `líder (nó ${this.leaderId}) não responde`, { leader: this.leaderId });
    this.leaderId = null;
    this.start('falha do líder');
  }

  setLeader(leaderId) {
    const previous = this.leaderId;
    this.leaderId = leaderId;
    if (previous !== leaderId) this.node.onLeaderChange(leaderId, previous);
  }
}
