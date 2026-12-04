// Gera o gráfico da análise de desempenho (SVG) a partir do JSON gravado por scripts/bench.js.
// Uso: node scripts/bench-chart.js [docs/desempenho/bench-strong-....json] [--out docs/desempenho/desempenho.svg]
import fs from 'node:fs';
import path from 'node:path';
import { parseArgs } from 'node:util';

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: { out: { type: 'string', default: 'docs/desempenho/desempenho.svg' } },
});

function latest(dir, pattern) {
  const files = fs.readdirSync(dir).filter((f) => pattern.test(f)).sort();
  if (!files.length) throw new Error(`nenhum resultado em ${dir}`);
  return path.join(dir, files.at(-1));
}

const file = positionals[0] ?? latest('docs/desempenho', /^bench-strong-.*\.json$/);
const data = JSON.parse(fs.readFileSync(file, 'utf8'));
const cluster = data.groups.filter((g) => g.nodes > 0);

// Cores e tipografia (paleta de referência da skill de visualização, modo claro).
const C = { surface: '#ffffff', ink: '#191919', ink2: '#666666', grid: '#e7e7e7', axis: '#c2c2c2', series: '#257de0', ref: '#9c9c9c' };
const FONT = `'Segoe UI', system-ui, -apple-system, sans-serif`;
const W = 820;
const H = 360;
const TOP = 104;
const BOTTOM = 300;
const num = (x, digits = 1) => x.toFixed(digits).replace('.', ',').replace('-', '−');
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;');
const parts = [];
const text = (x, y, s, { size = 13, color = C.ink2, anchor = 'start', weight = 400 } = {}) =>
  parts.push(`<text x="${x}" y="${y}" font-size="${size}" fill="${color}" text-anchor="${anchor}" font-weight="${weight}">${esc(s)}</text>`);
const line = (x1, y1, x2, y2, color, width = 1) =>
  parts.push(`<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${color}" stroke-width="${width}" stroke-linecap="round"/>`);

function niceStep(span, target = 5) {
  const raw = span / target;
  const power = 10 ** Math.floor(Math.log10(raw));
  return [1, 2, 2.5, 5, 10].map((m) => m * power).find((s) => span / s <= target) ?? raw;
}

// ---------- Painel A: speedup x número de nós ----------
{
  const left = 16;
  const x0 = 56;
  const x1 = 370;
  const maxN = Math.max(...cluster.map((g) => g.nodes));
  const yMax = Math.max(maxN, Math.ceil(Math.max(...cluster.map((g) => g.speedup))));
  const sx = (n) => x0 + (n / (maxN + 0.5)) * (x1 - x0);
  const sy = (v) => BOTTOM - (v / yMax) * (BOTTOM - TOP);
  text(left, 26, 'Speedup em relação a uma máquina', { size: 17, color: C.ink, weight: 600 });
  text(left, 48, 'tempo em uma máquina ÷ tempo com N nós', { size: 13 });
  line(left, 72, left + 20, 72, C.series, 2);
  text(left + 26, 76, 'medido');
  line(left + 84, 72, left + 104, 72, C.ref, 1.5);
  text(left + 110, 76, 'ideal (N vezes)');
  const step = yMax > 8 ? 4 : 2;
  for (let v = 0; v <= yMax; v += step) {
    line(x0, sy(v), x1, sy(v), v === 0 ? C.axis : C.grid);
    text(x0 - 8, sy(v) + 4, `${v}×`, { anchor: 'end' });
  }
  for (const g of cluster) text(sx(g.nodes), BOTTOM + 20, String(g.nodes), { anchor: 'middle' });
  text((x0 + x1) / 2, BOTTOM + 44, 'número de nós (processos)', { anchor: 'middle' });
  line(sx(1), sy(1), sx(maxN), sy(maxN), C.ref, 1.5);
  const points = cluster.map((g) => `${sx(g.nodes).toFixed(1)},${sy(g.speedup).toFixed(1)}`).join(' ');
  parts.push(`<polyline points="${points}" fill="none" stroke="${C.series}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>`);
  for (const g of cluster) {
    parts.push(`<circle cx="${sx(g.nodes)}" cy="${sy(g.speedup)}" r="4.5" fill="${C.series}" stroke="${C.surface}" stroke-width="2"/>`);
  }
  const last = cluster.at(-1);
  text(sx(last.nodes), sy(last.speedup) + 24, `${num(last.speedup)}×`, { size: 14, color: C.ink, anchor: 'middle', weight: 600 });
}

// ---------- Painel B: qualidade da rota x número de nós ----------
{
  const left = 440;
  const x0 = 476;
  const x1 = 776; // folga à direita para o rótulo da última barra
  const lo = Math.min(0, ...cluster.map((g) => g.bestVsSingleMin));
  const hi = Math.max(0, ...cluster.map((g) => g.bestVsSingleMax));
  const step = niceStep(hi - lo || 1, 4);
  const yLo = Math.floor(lo / step) * step;
  const yHi = Math.ceil(hi / step) * step;
  const sy = (v) => BOTTOM - ((v - yLo) / (yHi - yLo || 1)) * (BOTTOM - TOP);
  const band = (x1 - x0) / cluster.length;
  const cx = (i) => x0 + band * (i + 0.5);
  text(left, 26, 'Qualidade da melhor rota', { size: 17, color: C.ink, weight: 600 });
  text(left, 48, 'diferença para uma máquina; negativo = rota mais curta', { size: 13 });
  text(left, 76, 'barra: média; traço: mínimo e máximo de 3 instâncias', { size: 13 });
  const decimals = step < 1 ? 1 : 0;
  for (let v = yLo; v <= yHi + 1e-9; v += step) {
    line(x0, sy(v), x1, sy(v), Math.abs(v) < 1e-9 ? C.axis : C.grid);
    text(x0 - 8, sy(v) + 4, `${v > 0 ? '+' : ''}${num(v, decimals)}%`, { anchor: 'end' });
  }
  cluster.forEach((g, i) => {
    const w = 24;
    const barLeft = cx(i) - w / 2;
    const base = sy(0);
    const end = sy(g.bestVsSingle);
    const height = Math.abs(end - base);
    if (height >= 0.5) {
      const r = Math.min(4, height);
      const dir = end < base ? 1 : -1; // 1 = barra para cima
      parts.push(
        `<path d="M${barLeft},${base} V${end + dir * r} Q${barLeft},${end} ${barLeft + r},${end} H${barLeft + w - r} Q${barLeft + w},${end} ${barLeft + w},${end + dir * r} V${base} Z" fill="${C.series}"/>`,
      );
    }
    const wTop = sy(g.bestVsSingleMax);
    const wBottom = sy(g.bestVsSingleMin);
    if (wBottom - wTop > 1) {
      line(cx(i), wTop, cx(i), wBottom, C.ink, 1);
      line(cx(i) - 5, wTop, cx(i) + 5, wTop, C.ink, 1);
      line(cx(i) - 5, wBottom, cx(i) + 5, wBottom, C.ink, 1);
    }
    const label = `${g.bestVsSingle > 0 ? '+' : ''}${num(g.bestVsSingle)}%`;
    if (height < 1) text(cx(i), base - 10, label, { size: 14, color: C.ink, anchor: 'middle', weight: 600 });
    else text(cx(i) + w / 2 + 4, end + 5, label, { size: 13, color: C.ink, weight: 600 });
    text(cx(i), BOTTOM + 20, String(g.nodes), { anchor: 'middle' });
  });
  text((x0 + x1) / 2, BOTTOM + 44, 'número de nós (processos)', { anchor: 'middle' });
}

const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" font-family="${FONT}">
<rect width="${W}" height="${H}" fill="${C.surface}"/>
${parts.join('\n')}
</svg>
`;
fs.mkdirSync(path.dirname(values.out), { recursive: true });
fs.writeFileSync(values.out, svg);
console.log(`gráfico gravado em ${values.out} (dados: ${file})`);
