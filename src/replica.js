// Controle de réplicas, lado do backup. O líder (primário) mantém o estado do coordenador do job
// e envia cópias dele a todos os outros nós vivos (backups) com a mensagem Replicate. Cada nó
// guarda só a cópia mais nova; se o líder cair, o nó que vencer a eleição continua o job a partir
// dela, sem perder a melhor rota global nem o progresso das ilhas.
//
// A versão de cada cópia é a marca de Lamport do evento que alterou o estado no primário. Como
// a marca cresce a cada evento e todo nó que recebe uma mensagem passa a ter relógio maior que o
// dela, um novo primário numera suas versões acima das que já recebeu.
export class ReplicaStore {
  constructor() {
    this.state = null; // { job, members, version, progress, best, done }
    this.from = 0; // nó que enviou a cópia guardada
  }

  // Guarda a cópia se for mais nova que a atual. Devolve true se ela foi aceita.
  offer(state, from) {
    if (!state?.job?.jobId) return false;
    const version = Number(state.version) || 0;
    if (this.state && !isNewer(version, from, this.state.version, this.from)) return false;
    this.state = {
      job: state.job,
      members: [...(state.members ?? [])],
      version,
      progress: (state.progress ?? []).map((p) => ({ ...p })),
      best: state.best?.tour?.length ? state.best : null,
      done: Boolean(state.done),
    };
    this.from = from;
    return true;
  }

  forJob(jobId) {
    return this.state?.job.jobId === jobId ? this.state : null;
  }
}

// Ordem total das versões: (marca de Lamport, ID do nó), a mesma usada para ordenar os logs.
export function isNewer(version, from, currentVersion, currentFrom) {
  return version > currentVersion || (version === currentVersion && from > currentFrom);
}
