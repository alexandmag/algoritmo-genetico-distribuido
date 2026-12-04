import { distanceMatrix, isValidTour, mulberry32, tourLength } from './tsp.js';

// Uma ilha do modelo de ilhas: tem população própria e evolui de forma independente.
// A cada época recebe imigrantes de outra ilha e fornece seus melhores como emigrantes.
export class GeneticIsland {
  constructor(cities, params, seed) {
    this.n = cities.length;
    this.dist = distanceMatrix(cities);
    this.params = params;
    this.rng = mulberry32(seed);
    this.generation = 0;
    this.population = [];
    for (let i = 0; i < params.population; i++) {
      this.population.push(this.evaluate(randomTour(this.n, this.rng)));
    }
    this.population.sort(byLength);
  }

  evaluate(tour) {
    return { tour, length: tourLength(tour, this.dist) };
  }

  // Cada geração: elitismo + (seleção por torneio -> cruzamento OX -> mutação por inversão).
  evolve(generations) {
    const { population: size, elitism, mutationRate, tournamentSize } = this.params;
    for (let g = 0; g < generations; g++) {
      const next = this.population.slice(0, elitism);
      while (next.length < size) {
        const a = tournament(this.population, tournamentSize, this.rng);
        const b = tournament(this.population, tournamentSize, this.rng);
        const child = orderCrossover(a.tour, b.tour, this.rng);
        if (this.rng() < mutationRate) invertSegment(child, this.rng);
        next.push(this.evaluate(child));
      }
      next.sort(byLength);
      this.population = next;
      this.generation++;
    }
  }

  // Imigrantes substituem os piores indivíduos. Rotas inválidas são descartadas e o
  // comprimento é recalculado localmente: não confiamos no que veio pela rede.
  integrate(immigrants) {
    const limit = this.population.length - this.params.elitism;
    let accepted = 0;
    for (const immigrant of immigrants) {
      if (accepted >= limit) break;
      if (!isValidTour(immigrant.tour, this.n)) continue;
      this.population[this.population.length - 1 - accepted] = this.evaluate([...immigrant.tour]);
      accepted++;
    }
    if (accepted > 0) this.population.sort(byLength);
    return accepted;
  }

  best() {
    return copy(this.population[0]);
  }

  top(count) {
    return this.population.slice(0, count).map(copy);
  }
}

export function randomTour(n, rng) {
  const tour = Array.from({ length: n }, (_, i) => i);
  for (let i = n - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [tour[i], tour[j]] = [tour[j], tour[i]];
  }
  return tour;
}

// Order Crossover (OX1): copia um trecho do pai A e completa as posições restantes
// com as cidades que faltam, na ordem em que aparecem no pai B.
export function orderCrossover(a, b, rng) {
  const n = a.length;
  let i = Math.floor(rng() * n);
  let j = Math.floor(rng() * n);
  if (i > j) [i, j] = [j, i];
  const child = new Array(n);
  const used = new Uint8Array(n);
  for (let k = i; k <= j; k++) {
    child[k] = a[k];
    used[a[k]] = 1;
  }
  let pos = (j + 1) % n;
  for (let k = 0; k < n; k++) {
    const city = b[(j + 1 + k) % n];
    if (used[city]) continue;
    child[pos] = city;
    pos = (pos + 1) % n;
  }
  return child;
}

// Mutação por inversão: inverte um trecho da rota (equivale a um movimento 2-opt aleatório).
export function invertSegment(tour, rng) {
  let i = Math.floor(rng() * tour.length);
  let j = Math.floor(rng() * tour.length);
  if (i > j) [i, j] = [j, i];
  while (i < j) {
    [tour[i], tour[j]] = [tour[j], tour[i]];
    i++;
    j--;
  }
}

function tournament(population, size, rng) {
  let best = population[Math.floor(rng() * population.length)];
  for (let i = 1; i < size; i++) {
    const other = population[Math.floor(rng() * population.length)];
    if (other.length < best.length) best = other;
  }
  return best;
}

function byLength(a, b) {
  return a.length - b.length;
}

function copy(individual) {
  return { tour: [...individual.tour], length: individual.length };
}
