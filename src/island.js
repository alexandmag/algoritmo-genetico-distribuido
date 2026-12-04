import { GaWorker } from './ga/worker-client.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));

// Papel de cada membro do job: executa uma ilha do AG na thread de cálculo e, ao fim de
// cada época, envia emigrantes ao próximo nó vivo do anel e o progresso ao líder.
// A comunicação de uma época acontece enquanto a época seguinte já está sendo calculada.
export class IslandRunner {
  // startEpoch > 0: ilha reintegrada a um job em andamento (o nó voltou depois de uma queda);
  // seeds: melhores rotas conhecidas, que entram na população inicial como imigrantes.
  constructor({ node, job, members, startEpoch = 0, seeds = [] }) {
    this.node = node;
    this.job = job;
    this.ring = [...members].sort((a, b) => a - b);
    this.startEpoch = startEpoch;
    this.epoch = startEpoch;
    this.best = null;
    this.finished = false;
    this.stopped = false;
    this.inbox = [...seeds];
    this.migrationTarget = null;
    this.skipped = 0; // épocas sem comunicação (a rodada anterior ainda não tinha terminado)
    this.worker = new GaWorker();
  }

  async run() {
    const { jobId, cities, params, seed } = this.job;
    let network = null; // rodada de comunicação em andamento
    let finalSent = false; // o relatório da última época chegou a ser enviado
    try {
      // Cada ilha usa uma semente diferente para explorar outra região do espaço de busca.
      const init = await this.worker.init(cities, params, (seed + this.node.id * 7919 + this.startEpoch) >>> 0);
      this.best = init.best;
      const from = this.startEpoch ? ` a partir da época ${this.startEpoch} (reintegrada)` : '';
      this.node.local(
        'island.start',
        `ilha iniciada${from}: ${params.population} indivíduos, ${params.epochs} épocas de ${params.generationsPerEpoch} gerações`,
        { jobId, startEpoch: this.startEpoch },
      );
      while (!this.stopped && this.epoch < params.epochs) {
        const immigrants = this.inbox.splice(0);
        const result = await this.worker.runEpoch(params.generationsPerEpoch, immigrants, params.migrants);
        if (this.stopped) break;
        this.epoch++;
        this.best = result.best;
        if (this.epoch === params.epochs) {
          this.finished = true;
          this.node.onIslandFinished(this);
        }
        // A ilha nunca espera a rede: se a comunicação da época anterior ainda está pendente
        // (por exemplo, aguardando o prazo de uma mensagem perdida), esta época não migra.
        if (network) {
          this.skipped++;
          continue;
        }
        network = Promise.all([
          this.finished ? null : this.migrate(result.emigrants),
          this.node.sendProgress(this.progress()),
        ]).finally(() => {
          network = null;
        });
        if (this.finished) finalSent = true;
      }
    } catch (err) {
      if (!this.stopped) throw err;
    } finally {
      await this.worker.terminate();
    }
    await network;
    // Ilha concluída: repete o relatório final até o líder encerrar o job (StopJob). Isso cobre a
    // perda do relatório final ou do StopJob e uma troca de líder nesse intervalo.
    let wait = finalSent;
    while (this.finished && !this.stopped && this.node.jobState === 'finished') {
      if (wait) await sleep(this.node.timing.finalReportIntervalMs);
      wait = true;
      if (this.stopped || this.node.jobState !== 'finished') break;
      await this.node.sendProgress(this.progress());
    }
  }

  receiveImmigrants(individuals) {
    this.inbox.push(...individuals);
    const limit = this.job.params.migrants * this.ring.length;
    if (this.inbox.length > limit) this.inbox.splice(0, this.inbox.length - limit); // descarta os mais antigos
  }

  // Novo anel após a reintegração de um nó.
  setRing(members) {
    this.ring = [...members].sort((a, b) => a - b);
  }

  // Envia os emigrantes ao próximo nó vivo do anel; se a chamada falhar, tenta o seguinte.
  async migrate(emigrants) {
    for (const target of this.successors()) {
      try {
        const request = { jobId: this.job.jobId, epoch: this.epoch, individuals: emigrants };
        const ack = await this.node.call(target, 'Migrate', request, this.node.timing.dataTimeoutMs);
        if (!ack.ok) continue;
        if (target !== this.migrationTarget) {
          this.node.local('island.ring', `migração passa a ir para o nó ${target}`, { jobId: this.job.jobId, target });
          this.migrationTarget = target;
        }
        return;
      } catch {
        // Destino falhou ou demorou demais: tenta o próximo do anel.
      }
    }
  }

  // Nós do anel depois deste, em ordem circular, só os que o detector considera vivos.
  successors() {
    const i = this.ring.indexOf(this.node.id);
    return [...this.ring.slice(i + 1), ...this.ring.slice(0, i)].filter((id) => this.node.isAlive(id));
  }

  progress() {
    return { jobId: this.job.jobId, epoch: this.epoch, best: this.best, finished: this.finished };
  }

  stop() {
    this.stopped = true;
    this.worker.terminate();
  }
}
