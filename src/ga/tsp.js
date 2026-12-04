// Instâncias do Problema do Caixeiro Viajante (PCV) e utilitários de rota.

// Gerador pseudoaleatório determinístico (mulberry32): mesma semente, mesma sequência.
// Permite reproduzir uma execução e dar a cada ilha um fluxo aleatório diferente.
export function mulberry32(seed) {
  let a = seed >>> 0;
  return function next() {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export function randomCities(count, seed, size = 1000) {
  const rng = mulberry32(seed);
  return Array.from({ length: count }, () => ({ x: rng() * size, y: rng() * size }));
}

// Matriz de distâncias euclidianas, linearizada (dist[i * n + j]) para acesso rápido.
export function distanceMatrix(cities) {
  const n = cities.length;
  const dist = new Float64Array(n * n);
  for (let i = 0; i < n; i++) {
    for (let j = i + 1; j < n; j++) {
      const d = Math.hypot(cities[i].x - cities[j].x, cities[i].y - cities[j].y);
      dist[i * n + j] = d;
      dist[j * n + i] = d;
    }
  }
  return dist;
}

// Comprimento do ciclo completo, incluindo a volta para a cidade inicial.
export function tourLength(tour, dist) {
  const n = tour.length;
  let total = 0;
  for (let i = 0; i < n; i++) {
    total += dist[tour[i] * n + tour[(i + 1) % n]];
  }
  return total;
}

// Uma rota válida visita cada uma das n cidades exatamente uma vez.
export function isValidTour(tour, n) {
  if (!Array.isArray(tour) || tour.length !== n) return false;
  const seen = new Uint8Array(n);
  for (const city of tour) {
    if (!Number.isInteger(city) || city < 0 || city >= n || seen[city]) return false;
    seen[city] = 1;
  }
  return true;
}
