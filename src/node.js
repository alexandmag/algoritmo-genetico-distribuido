import { BullyElection } from './election.js';
import { JobCoordinator } from './coordinator.js';
import { FailureDetector } from './failure-detector.js';
import { FaultInjector } from './faults.js';
import { IslandRunner } from './island.js';
import { LamportClock } from './lamport.js';
import { EventLog } from './logger.js';
import { ReplicaStore } from './replica.js';
import { createClient, grpc, startServer, unary } from './rpc.js';

const DEFAULT_TIMING = {
  heartbeatIntervalMs: 1000,
  heartbeatTimeoutMs: 700,
  heartbeatMaxMisses: 3,
  electionTimeoutMs: 1000,
  coordinatorTimeoutMs: 3000,
  rpcTimeoutMs: 2000,
  dataTimeoutMs: 500, // Migrate e ReportProgress: mensagens pequenas e frequentes
  finalReportIntervalMs: 1000, // repetição do relatório final da ilha até chegar o StopJob
};

// Mensagens mostradas no terminal; as demais (migrações, progresso, réplicas) vão só para o log.
const LOUD = new Set(['Election', 'Coordinator', 'SubmitJob', 'StartJob', 'SyncJob', 'StopJob']);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));

function lostMessage(method, where) {
  const err = new Error(`${method}: ${where} perdida (falha injetada)`);
  err.code = grpc.status.DEADLINE_EXCEEDED;
  err.details = `${where} perdida (falha injetada)`;
  return err;
}

// Um nó do cluster. Todos os nós rodam o mesmo código; o papel de líder é decidido pela eleição.
// Todo nó é servidor gRPC (recebe mensagens) e cliente dos demais (envia mensagens).
export class ClusterNode {
  constructor({ id, nodes, logDir = 'logs', resultsDir = 'results', timing = {}, faults = {} }) {
    this.id = id;
    this.self = nodes.find((n) => n.id === id);
    if (!this.self) throw new Error(`o nó ${id} não está na configuração do cluster`);
    this.timing = { ...DEFAULT_TIMING, ...timing };
    this.resultsDir = resultsDir;
    const peers = nodes.filter((n) => n.id !== id);
    this.peerIds = peers.map((n) => n.id).sort((a, b) => a - b);
    this.clients = new Map(peers.map((n) => [n.id, createClient(`${n.host}:${n.port}`)]));
    this.log = new EventLog(id, logDir);
    this.clock = new LamportClock();
    this.clock.time = this.log.lastLamport();
    this.faults = new FaultInjector(faults);
    this.replica = new ReplicaStore(); // cópia do estado do líder (este nó como backup)

    this.election = new BullyElection({
      node: this,
      peerIds: this.peerIds,
      electionTimeoutMs: this.timing.electionTimeoutMs,
      coordinatorTimeoutMs: this.timing.coordinatorTimeoutMs,
    });
    this.detector = new FailureDetector({
      peerIds: this.peerIds,
      ping: (peerId, timeoutMs) =>
        unary(this.clients.get(peerId), 'Heartbeat', { meta: { senderId: this.id, lamport: 0 } }, timeoutMs),
      intervalMs: this.timing.heartbeatIntervalMs,
      timeoutMs: this.timing.heartbeatTimeoutMs,
      maxMisses: this.timing.heartbeatMaxMisses,
      onUp: (peerId) => this.log.info(`nó ${peerId} está acessível`),
      onDown: (peerId) => this.onPeerDown(peerId),
      onJobChange: (peerId, previous, current) => this.coordinator?.onMemberJobChange(peerId, previous, current),
      onRound: () => {
        try {
          this.coordinator?.tick();
        } catch (err) {
          this.log.info(`erro no coordenador: ${err.message}`);
        }
      },
    });

    this.job = null; // JobSpec do job atual
    this.members = []; // nós que receberam o job (definem o anel de migração)
    this.island = null; // IslandRunner, se este nó é membro do job
    this.jobState = 'idle'; // idle | running | finished | done
    this.finalBest = null;
    this.coordinator = null; // JobCoordinator, só enquanto este nó for o líder
    this.server = null;
  }

  get leaderId() {
    return this.election.leaderId;
  }

  async start() {
    this.server = await startServer(this.self.port, this.handlers());
    this.log.info(`servidor gRPC na porta ${this.self.port}; outros nós: ${this.peerIds.join(', ') || 'nenhum'}`);
    if (this.faults.enabled) this.log.info(`injeção de falhas ativa: ${this.faults.describe()}`);
    this.detector.start();
    this.election.start('inicialização');
  }

  async stop() {
    this.detector.stop();
    this.island?.stop();
    this.server?.forceShutdown();
    for (const client of this.clients.values()) client.close();
    this.log.close();
  }

  // ---------- Relógio de Lamport aplicado às mensagens ----------

  // Evento local: incrementa o relógio e registra.
  local(type, text, data = {}, options) {
    this.log.event(this.clock.tick(), type, text, data, options);
  }

  // Envio: incrementa o relógio e anexa a marca à mensagem. A resposta também traz a marca
  // do outro nó, então aplicamos a regra de recebimento quando ela chega.
  async call(peerId, method, payload, timeoutMs = this.timing.rpcTimeoutMs) {
    const lamport = this.clock.tick();
    const quiet = !LOUD.has(method);
    this.log.event(lamport, `send.${method}`, `→ ${method} para o nó ${peerId}`, { to: peerId }, { quiet });
    let reply;
    try {
      reply = await this.transmit(peerId, method, { ...payload, meta: { senderId: this.id, lamport } }, timeoutMs);
    } catch (err) {
      if (!quiet) this.log.info(`${method} para o nó ${peerId} falhou (${err.details || grpc.status[err.code] || err.message})`);
      throw err;
    }
    const received = this.clock.receive(reply.meta?.lamport);
    this.detector.markAlive(peerId);
    this.log.event(received, `reply.${method}`, `← resposta de ${method} do nó ${peerId}`, { from: peerId }, { quiet: true });
    return reply;
  }

  // Entrega a mensagem pela rede. Com a injeção de falhas ativa, pode atrasá-la ou perdê-la
  // (na ida ou na volta); a perda só é percebida quando o prazo da chamada se esgota.
  async transmit(peerId, method, request, timeoutMs) {
    const client = this.clients.get(peerId);
    const { delay, drop } = this.faults.plan();
    if (!delay && !drop) return unary(client, method, request, timeoutMs);
    const deadline = Date.now() + timeoutMs;
    await sleep(Math.min(delay, timeoutMs));
    const lamport = request.meta.lamport;
    if (drop === 'request') {
      this.log.event(lamport, 'fault.drop', `(falha injetada) ${method} para o nó ${peerId} perdida na ida`, { to: peerId, method }, { quiet: true });
      await sleep(deadline - Date.now());
      throw lostMessage(method, 'requisição');
    }
    const reply = await unary(client, method, request, Math.max(1, deadline - Date.now()));
    if (drop === 'reply') {
      this.log.event(lamport, 'fault.drop', `(falha injetada) resposta de ${method} do nó ${peerId} perdida`, { to: peerId, method }, { quiet: true });
      await sleep(deadline - Date.now());
      throw lostMessage(method, 'resposta');
    }
    return reply;
  }

  // Reenvio com espera exponencial (backoff) enquanto o destino parecer vivo. Usado só em
  // mensagens idempotentes: receber a mesma mensagem duas vezes não muda o resultado.
  async callRetry(peerId, method, payload, { attempts = 3, timeoutMs, backoffMs = 250 } = {}) {
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.call(peerId, method, payload, timeoutMs);
      } catch (err) {
        if (attempt >= attempts || !this.isAlive(peerId)) throw err;
        await sleep(backoffMs * 2 ** (attempt - 1));
      }
    }
  }

  // Recebimento: envolve cada handler gRPC aplicando relógio = max(relógio, t) + 1 na chegada
  // e marcando a resposta com um novo tick.
  handle(method, fn) {
    return (call, callback) => {
      const request = call.request;
      const from = request.meta?.senderId ?? 0;
      const received = this.clock.receive(request.meta?.lamport);
      if (from) this.detector.markAlive(from);
      const origin = from ? `do nó ${from}` : 'do cliente';
      this.log.event(received, `recv.${method}`, `← ${method} ${origin}`, { from }, { quiet: !LOUD.has(method) });
      Promise.resolve()
        .then(() => fn(request, from))
        .then((reply) => callback(null, { ...reply, meta: { senderId: this.id, lamport: this.clock.tick() } }))
        .catch((err) => callback({ code: grpc.status.INTERNAL, message: err.message }));
    };
  }

  handlers() {
    return {
      Election: this.handle('Election', (_req, from) => this.election.onElection(from)),
      Coordinator: this.handle('Coordinator', (req) => {
        this.election.onCoordinator(req.leaderId);
        return { ok: true };
      }),
      Heartbeat: (call, callback) => {
        this.detector.markAlive(call.request.meta?.senderId);
        callback(null, { meta: { senderId: this.id, lamport: 0 }, leaderId: this.leaderId ?? 0, jobId: this.activeJobId() });
      },
      SubmitJob: this.handle('SubmitJob', (req) => this.onSubmitJob(req.job)),
      StartJob: this.handle('StartJob', (req) =>
        this.startIsland(req.job, req.members, { startEpoch: req.startEpoch, seeds: req.seeds }),
      ),
      Migrate: this.handle('Migrate', (req, from) => this.onMigrate(req, from)),
      ReportProgress: this.handle('ReportProgress', (req, from) => this.onProgress(req, from)),
      SyncJob: this.handle('SyncJob', (req, from) => this.onSyncJob(req, from)),
      StopJob: this.handle('StopJob', (req) => this.onStopJob(req)),
      Replicate: this.handle('Replicate', (req, from) => this.onReplicate(req, from)),
      GetStatus: (_call, callback) => callback(null, this.status()),
    };
  }

  // ---------- Liderança e falhas ----------

  onLeaderChange(leaderId, previous) {
    const before = previous ? ` (antes: nó ${previous})` : '';
    this.local('leader.change', `novo líder: nó ${leaderId}${before}`, { leader: leaderId, previous });
    if (leaderId === this.id) {
      // Havia um job em andamento: este nó assume a coordenação dele.
      const pending = this.recoverableJob();
      if (pending) this.adoptJob(pending.job, pending.members, pending.reason);
    } else {
      this.coordinator = null;
      // Reenvia o último progresso para o novo líder conhecer (ou recuperar) o estado desta ilha.
      if (this.island && this.jobState !== 'done') this.sendProgress(this.island.progress());
    }
  }

  // Job que um novo líder deve continuar: o que ele executa como ilha ou o da réplica local.
  recoverableJob() {
    if (this.job && this.jobState !== 'done') return { job: this.job, members: this.members, reason: 'job já conhecido por este nó' };
    const replica = this.replica.state;
    if (replica && !replica.done) return { job: replica.job, members: replica.members, reason: 'job conhecido pela réplica local' };
    return null;
  }

  onPeerDown(peerId) {
    this.log.info(`nó ${peerId} parou de responder aos heartbeats`);
    if (peerId === this.leaderId) this.election.leaderFailed();
    this.coordinator?.onMemberDown(peerId);
  }

  isAlive(id) {
    return id === this.id || this.detector.isAlive(id);
  }

  peerJob(id) {
    return id === this.id ? this.activeJobId() : this.detector.jobOf(id);
  }

  activeJobId() {
    return this.job && this.jobState !== 'done' ? this.job.jobId : '';
  }

  // ---------- Job: submissão e distribuição (líder) ----------

  async onSubmitJob(spec) {
    // O identificador é definido na primeira vez que o job entra no cluster. Assim, se a
    // submissão for repetida (resposta perdida), o líder reconhece que é o mesmo job.
    const job = { ...spec, jobId: spec.jobId || `job-${Date.now()}-${this.id}` };
    const leader = this.leaderId;
    if (leader === this.id) return this.launchJob(job);
    if (leader == null) return { accepted: false, detail: 'sem líder no momento (eleição em andamento); tente de novo' };
    // Este nó não é o líder: repassa a submissão para ele.
    const reply = await this.callRetry(leader, 'SubmitJob', { job }, { timeoutMs: 5000 });
    return { accepted: reply.accepted, jobId: reply.jobId, leaderId: reply.leaderId, detail: reply.detail };
  }

  async launchJob(spec) {
    if (this.coordinator?.job.jobId === spec.jobId) {
      return { accepted: true, jobId: spec.jobId, leaderId: this.id, detail: 'submissão repetida de um job já aceito' };
    }
    if (this.coordinator && !this.coordinator.done) {
      return { accepted: false, leaderId: this.id, detail: `o job ${this.coordinator.job.jobId} ainda está em execução` };
    }
    const job = { ...spec, startedAtMs: Date.now() };
    const members = [this.id, ...this.detector.alivePeers()].sort((a, b) => a - b);
    this.coordinator = new JobCoordinator({ node: this, job, members });
    this.local('job.launch', `distribui o job ${job.jobId} (${job.cities.length} cidades) para as ilhas [${members.join(', ')}]`, {
      jobId: job.jobId,
      members,
    });
    this.startIsland(job, members);

    const remote = members.filter((id) => id !== this.id);
    const acks = await Promise.allSettled(remote.map((id) => this.callRetry(id, 'StartJob', { job, members })));
    const started = remote.filter((_, i) => acks[i].status === 'fulfilled' && acks[i].value.ok);
    const islands = [this.id, ...started].sort((a, b) => a - b);
    this.coordinator.activate(islands);
    // Replicação síncrona: quando o cliente recebe a confirmação, todos os nós vivos já têm o job.
    await this.coordinator.replicate({ wait: true });
    return { accepted: true, jobId: job.jobId, leaderId: this.id, detail: `ilhas: ${islands.join(', ')}` };
  }

  // Cria o coordenador de um job já em andamento (troca de líder no meio do job). Se este nó tem
  // uma réplica do estado do líder anterior, o coordenador parte dela.
  adoptJob(job, members, reason) {
    if (this.coordinator?.job.jobId === job.jobId) return this.coordinator;
    this.coordinator = new JobCoordinator({ node: this, job, members });
    const replica = this.replica.forJob(job.jobId);
    const restored = replica
      ? `; parte da réplica v${replica.version} (melhor ${replica.best ? replica.best.length.toFixed(1) : '-'})`
      : '';
    this.local('job.adopt', `assume a coordenação do job ${job.jobId} (${reason})${restored}`, {
      jobId: job.jobId,
      members,
      replicaVersion: replica?.version ?? 0,
    });
    if (replica) this.coordinator.restore(replica);
    const working = this.coordinator.members.filter((id) => this.isAlive(id) && this.peerJob(id) === job.jobId);
    if (this.island && this.job?.jobId === job.jobId) this.coordinator.onProgress(this.id, this.island.progress());
    this.coordinator.activate(working);
    return this.coordinator;
  }

  // ---------- Job: execução da ilha (todos os membros) ----------

  startIsland(job, members, { startEpoch = 0, seeds = [] } = {}) {
    if (this.job?.jobId === job.jobId) {
      // Mesmo job: StartJob repetido (retransmissão) ou nova lista de membros (reintegração).
      if (this.jobState === 'done') return { ok: false, detail: 'job-concluido' };
      this.updateMembers(members);
      if (this.island || !members.includes(this.id)) return { ok: true };
    }
    this.island?.stop();
    this.job = job;
    this.members = members;
    this.finalBest = null;
    this.island = null;
    this.jobState = 'idle';
    if (!members.includes(this.id)) return { ok: true };
    this.jobState = 'running';
    this.island = new IslandRunner({ node: this, job, members, startEpoch, seeds });
    this.island.run().catch((err) => this.log.info(`erro na ilha: ${err.message}`));
    return { ok: true };
  }

  updateMembers(members) {
    const changed = members.join(',') !== this.members.join(',');
    this.members = members;
    this.island?.setRing(members);
    if (changed) this.local('island.members', `anel de migração atualizado: [${members.join(', ')}]`, { members }, { quiet: true });
  }

  onIslandFinished(island) {
    if (this.jobState !== 'running') return;
    this.jobState = 'finished';
    this.local('island.finished', `ilha concluiu ${island.epoch} épocas (melhor local ${island.best.length.toFixed(1)}); aguardando o líder`, {
      jobId: this.job.jobId,
      length: island.best.length,
    });
  }

  onMigrate(req, from) {
    if (!this.island || this.job?.jobId !== req.jobId) return { ok: false, detail: 'job-desconhecido' };
    this.island.receiveImmigrants(req.individuals);
    return { ok: true };
  }

  // Envia o progresso da ilha ao líder atual. Se o líder ainda não conhece o job (ex.: um nó
  // que voltou e venceu a eleição), envia o estado do job e a réplica local com SyncJob.
  async sendProgress(progress) {
    const leader = this.leaderId;
    if (leader == null) return; // eleição em andamento: o novo líder recebe o próximo relatório
    if (leader === this.id) {
      let coordinator = this.coordinator;
      if (coordinator?.job.jobId !== progress.jobId) {
        if (coordinator && !coordinator.done) return; // coordena outro job
        coordinator = this.adoptJob(this.job, this.members, 'líder sem coordenador');
      }
      coordinator.onProgress(this.id, progress);
      return;
    }
    try {
      const ack = await this.call(leader, 'ReportProgress', progress, this.timing.dataTimeoutMs);
      if (!ack.ok && ack.detail === 'job-desconhecido') {
        const replica = this.replica.forJob(this.job.jobId) ?? undefined;
        await this.call(leader, 'SyncJob', { job: this.job, members: this.members, progress, replica });
      }
    } catch {
      // Líder inacessível ou mensagem perdida: o próximo relatório tenta de novo e, se o líder
      // caiu, o detector de falhas dispara uma nova eleição.
    }
  }

  // ---------- Job: coordenação (líder) ----------

  onProgress(req, from) {
    if (!this.coordinator || this.coordinator.job.jobId !== req.jobId) return { ok: false, detail: 'job-desconhecido' };
    this.coordinator.onProgress(from, req);
    return { ok: true };
  }

  onSyncJob(req, from) {
    if (this.leaderId !== this.id) return { ok: false, detail: 'este nó não é o líder' };
    if (this.coordinator && !this.coordinator.done && this.coordinator.job.jobId !== req.job.jobId) {
      return { ok: false, detail: 'outro job em execução' };
    }
    // A réplica guardada pelo remetente pode ser mais nova que a deste nó.
    if (req.replica?.job?.jobId === req.job.jobId) this.replica.offer(req.replica, from);
    if (this.coordinator?.job.jobId !== req.job.jobId) this.adoptJob(req.job, req.members, `estado recebido do nó ${from}`);
    else if (req.replica?.job?.jobId === req.job.jobId) this.coordinator.restore(req.replica);
    this.coordinator.onProgress(from, req.progress);
    return { ok: true };
  }

  onStopJob(req) {
    if (this.job?.jobId !== req.jobId) return { ok: false, detail: 'job-desconhecido' };
    if (this.jobState === 'done') return { ok: true };
    this.island?.stop();
    this.jobState = 'done';
    this.finalBest = req.best;
    this.local('job.stop', `job ${req.jobId} encerrado: melhor rota global = ${req.best.length.toFixed(1)}`, {
      jobId: req.jobId,
      length: req.best.length,
    });
    return { ok: true };
  }

  // ---------- Controle de réplicas (backup) ----------

  onReplicate(req, from) {
    if (this.leaderId === this.id) return { ok: false, detail: 'este nó é o primário' };
    if (!this.replica.offer(req, from)) return { ok: false, detail: 'versao-antiga' };
    return { ok: true };
  }

  status() {
    const replica = this.coordinator ? { version: this.coordinator.version, best: this.coordinator.best } : this.replica.state;
    return {
      meta: { senderId: this.id, lamport: this.clock.now() },
      nodeId: this.id,
      leaderId: this.leaderId ?? 0,
      role: this.leaderId === this.id ? 'líder' : 'seguidor',
      jobId: this.job?.jobId ?? '',
      jobState: this.jobState,
      epoch: this.island?.epoch ?? 0,
      bestLength: this.finalBest?.length ?? this.island?.best?.length ?? 0,
      alivePeers: this.detector.alivePeers(),
      replicaVersion: replica?.version ?? 0,
      replicaBest: replica?.best?.length ?? 0,
      dropped: this.faults.dropped,
    };
  }
}
