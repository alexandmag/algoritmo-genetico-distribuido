import fs from 'node:fs';
import path from 'node:path';
import { tourSvg } from './svg.js';

const byId = (a, b) => a - b;

// Papel do líder durante um job: acompanha o progresso das ilhas, mantém o melhor resultado
// global e decide quando o job termina. É também o primário do controle de réplicas: cada
// alteração de estado ganha uma versão nova, que é copiada para os outros nós (backups).
export class JobCoordinator {
  constructor({ node, job, members }) {
    this.node = node;
    this.job = job;
    this.members = [...members].sort(byId);
    this.active = new Set(); // ilhas que sabemos estar trabalhando neste job
    this.progress = new Map(); // nó -> { epoch, finished, length }
    this.best = null;
    this.ready = false;
    this.done = false;
    this.announced = false; // StopJob já liberado (depois da replicação síncrona do resultado)
    this.restoredDone = false; // a réplica recebida já dizia que o job tinha terminado
    // Após uma troca de líder, a duração continua contando do início original do job.
    this.startedAt = job.startedAtMs || Date.now();
    this.lastSummary = 0;

    // Controle de réplicas (primário-backup)
    this.version = 0; // marca de Lamport da última alteração do estado
    this.acked = new Map(); // backup -> maior versão confirmada
    this.inFlight = new Set(); // backups com Replicate em andamento

    // Reintegração de nós que voltam durante o job
    this.rejoining = new Set();
    this.declined = new Set(); // nós que recusaram (já tinham encerrado este job)
    this.changed();
  }

  get current() {
    return this.node.coordinator === this;
  }

  // Toda alteração do estado replicado ganha uma versão nova: um tick do relógio de Lamport.
  changed() {
    this.version = this.node.clock.tick();
  }

  // Só começa a decidir o término depois de saber quais ilhas receberam o job.
  activate(ids) {
    for (const id of ids) this.active.add(id);
    this.ready = true;
    if (this.restoredDone) {
      this.finish('resultado recuperado da réplica');
      return;
    }
    this.checkDone();
  }

  onProgress(fromId, report) {
    if (this.done) {
      if (this.announced) this.sendStop(fromId); // essa ilha não recebeu o StopJob (ex.: mensagem perdida)
      return;
    }
    const previous = this.progress.get(fromId);
    if (previous && report.epoch < previous.epoch) return; // relatório atrasado
    this.active.add(fromId);
    this.progress.set(fromId, { epoch: report.epoch, finished: report.finished, length: report.best?.length ?? null });
    if (report.best?.tour?.length && (!this.best || report.best.length < this.best.length)) {
      this.best = report.best;
      this.node.local(
        'job.best',
        `novo melhor global ${report.best.length.toFixed(1)} (ilha do nó ${fromId}, época ${report.epoch})`,
        { jobId: this.job.jobId, from: fromId, epoch: report.epoch, length: report.best.length },
        { quiet: true },
      );
    }
    this.changed();
    if (report.finished && !previous?.finished) this.replicate(); // mudança importante: replica já
    this.printSummary();
    this.checkDone();
  }

  onMemberDown(id) {
    if (this.done || !this.active.has(id)) return;
    this.active.delete(id);
    this.changed();
    this.node.local('job.member-lost', `ilha do nó ${id} perdida; o job segue com [${[...this.active].join(', ')}]`, {
      jobId: this.job.jobId,
      node: id,
    });
    this.checkDone();
  }

  // O nó respondeu ao heartbeat sem o job (reiniciou): a ilha dele foi perdida.
  onMemberJobChange(id, previous, current) {
    if (previous === this.job.jobId && current !== this.job.jobId) this.onMemberDown(id);
  }

  // Executado a cada rodada do detector de falhas (cerca de 1 s) enquanto este nó é o líder.
  tick() {
    this.replicate();
    if (this.ready && !this.done) this.reintegrate();
  }

  // O job termina quando todas as ilhas ativas concluíram suas épocas.
  checkDone() {
    if (!this.ready || this.done || !this.best) return;
    const pending = [...this.active].filter((id) => !this.progress.get(id)?.finished);
    if (pending.length === 0) this.finish();
  }

  finish(note = '') {
    if (this.done) return;
    this.done = true;
    this.changed();
    const seconds = (Date.now() - this.startedAt) / 1000;
    const suffix = note ? ` (${note})` : '';
    this.node.local(
      'job.done',
      `job ${this.job.jobId} concluído em ${seconds.toFixed(1)} s: melhor rota = ${this.best.length.toFixed(1)}${suffix}`,
      { jobId: this.job.jobId, length: this.best.length, seconds },
    );
    this.node.log.info(`resultado salvo em ${this.saveResult(seconds)}`);
    // Replicação síncrona do resultado antes de anunciá-lo: se este líder cair agora, quem
    // assumir já sabe que o job terminou e qual foi a melhor rota.
    this.replicate({ wait: true }).then(() => {
      if (!this.current) return;
      this.announced = true;
      for (const id of this.members) this.sendStop(id);
    });
  }

  sendStop(id) {
    const request = { jobId: this.job.jobId, reason: 'concluído', best: this.best };
    if (id === this.node.id) {
      this.node.onStopJob(request);
      return;
    }
    if (this.node.isAlive(id)) this.node.call(id, 'StopJob', request).catch(() => {});
  }

  // ---------- Controle de réplicas (primário) ----------

  snapshot() {
    return {
      job: this.job,
      members: this.members,
      version: this.version,
      progress: [...this.progress].map(([nodeId, p]) => ({ nodeId, epoch: p.epoch, finished: p.finished, length: p.length ?? 0 })),
      best: this.best ?? undefined,
      done: this.done,
    };
  }

  // Envia o estado aos nós vivos que ainda não confirmaram a versão atual. Chamado a cada rodada
  // do detector (replicação assíncrona, atraso de até ~1 s) e nos pontos críticos. Com wait, espera
  // as confirmações (replicação síncrona, usada no início e no fim do job).
  replicate({ wait = false } = {}) {
    const state = this.snapshot();
    const sends = [];
    for (const id of this.node.detector.alivePeers()) {
      if ((this.acked.get(id) ?? -1) >= state.version || this.inFlight.has(id)) continue;
      this.inFlight.add(id);
      sends.push(
        this.node
          .call(id, 'Replicate', state)
          .then((ack) => {
            if (ack.ok) this.acked.set(id, Math.max(this.acked.get(id) ?? -1, state.version));
            // O backup tinha uma versão maior (de um líder anterior). A resposta já avançou o
            // relógio deste nó; renumerar o estado faz a próxima cópia ser aceita.
            else if (ack.detail === 'versao-antiga' && this.current) this.changed();
          })
          .catch(() => {}) // backup inacessível ou mensagem perdida: a próxima rodada reenvia
          .finally(() => this.inFlight.delete(id)),
      );
    }
    const all = Promise.all(sends);
    return wait ? all : undefined;
  }

  // Novo primário: incorpora o estado de uma réplica (a melhor rota global, o progresso conhecido
  // pelo líder anterior e se o job já tinha terminado).
  restore(replica) {
    if (replica.best?.tour?.length && (!this.best || replica.best.length < this.best.length)) this.best = replica.best;
    for (const p of replica.progress ?? []) {
      const current = this.progress.get(p.nodeId);
      if (!current || p.epoch > current.epoch) {
        this.progress.set(p.nodeId, { epoch: p.epoch, finished: p.finished, length: p.length || null });
      }
    }
    for (const id of replica.members ?? []) if (!this.members.includes(id)) this.members = [...this.members, id].sort(byId);
    this.changed();
    if (replica.done) {
      this.restoredDone = true;
      if (this.ready) this.finish('resultado recuperado da réplica');
    }
  }

  // ---------- Reintegração ----------

  // Nós vivos que não estão no job (voltaram depois de uma queda, ou o próprio líder, que assumiu
  // sem ter uma ilha) recebem o job a partir da época atual, com a melhor rota global.
  reintegrate() {
    const epoch = this.currentEpoch();
    if (epoch >= this.job.params.epochs - 1) return; // perto do fim: não compensa
    for (const id of [this.node.id, ...this.node.detector.alivePeers()]) {
      if (this.active.has(id) || this.rejoining.has(id) || this.declined.has(id)) continue;
      if (this.node.peerJob(id) === this.job.jobId) continue; // já trabalha no job; o progresso vai chegar
      this.rejoin(id, epoch);
    }
  }

  currentEpoch() {
    let max = 0;
    for (const id of this.active) max = Math.max(max, this.progress.get(id)?.epoch ?? 0);
    return max;
  }

  async rejoin(id, startEpoch) {
    this.rejoining.add(id);
    if (!this.members.includes(id)) this.members = [...this.members, id].sort(byId);
    const seeds = this.best ? [this.best] : [];
    this.node.local('job.rejoin', `reintegra o nó ${id} ao job ${this.job.jobId} a partir da época ${startEpoch}`, {
      jobId: this.job.jobId,
      node: id,
      startEpoch,
    });
    let ok = false;
    try {
      const ack =
        id === this.node.id
          ? this.node.startIsland(this.job, this.members, { startEpoch, seeds })
          : await this.node.callRetry(id, 'StartJob', { job: this.job, members: this.members, startEpoch, seeds });
      ok = ack.ok;
      if (!ok) this.declined.add(id);
    } catch {
      // Não respondeu: se continuar vivo, a próxima rodada tenta de novo.
    } finally {
      this.rejoining.delete(id);
    }
    if (!ok || this.done || !this.current) return;
    this.active.add(id);
    this.progress.set(id, { epoch: startEpoch, finished: false, length: null });
    this.changed();
    // Atualiza o anel das outras ilhas: StartJob de um job que o nó já executa só troca os membros.
    for (const other of this.active) {
      if (other === id) continue;
      if (other === this.node.id) this.node.updateMembers(this.members);
      else this.node.call(other, 'StartJob', { job: this.job, members: this.members }).catch(() => {});
    }
    this.replicate();
  }

  // ---------- Resultado ----------

  saveResult(seconds) {
    fs.mkdirSync(this.node.resultsDir, { recursive: true });
    const base = path.join(this.node.resultsDir, this.job.jobId);
    const summary = {
      jobId: this.job.jobId,
      leader: this.node.id,
      members: this.members,
      cities: this.job.cities.length,
      seed: this.job.seed,
      params: this.job.params,
      seconds,
      bestLength: this.best.length,
      islands: Object.fromEntries(this.progress),
      tour: this.best.tour,
    };
    fs.writeFileSync(`${base}.json`, JSON.stringify(summary, null, 2));
    fs.writeFileSync(`${base}.svg`, tourSvg(this.job.cities, this.best.tour, `${this.job.jobId}: ${this.best.length.toFixed(1)}`));
    return `${base}.json`;
  }

  // Resumo no terminal do líder, no máximo a cada 2 s.
  printSummary() {
    const now = Date.now();
    if (now - this.lastSummary < 2000) return;
    this.lastSummary = now;
    const epochs = [...this.progress].map(([id, p]) => `nó ${id}: ${p.epoch}`).join(', ');
    this.node.log.info(`progresso (épocas) ${epochs} | melhor global ${this.best?.length.toFixed(1) ?? '-'}`);
  }
}
