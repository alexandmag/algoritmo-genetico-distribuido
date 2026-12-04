// Desenha uma rota em SVG (resultado de cada job; serve de figura para o relatório).
export function tourSvg(cities, tour, title) {
  const size = 600;
  const margin = 30;
  const header = 24;
  const xs = cities.map((c) => c.x);
  const ys = cities.map((c) => c.y);
  const minX = Math.min(...xs);
  const minY = Math.min(...ys);
  const span = Math.max(Math.max(...xs) - minX, Math.max(...ys) - minY) || 1;
  const scale = (size - 2 * margin) / span;
  const point = (c) => [(margin + (c.x - minX) * scale).toFixed(1), (header + margin + (c.y - minY) * scale).toFixed(1)];
  const path = tour.map((i) => point(cities[i]).join(',')).join(' ');
  const dots = cities.map((c) => {
    const [x, y] = point(c);
    return `<circle cx="${x}" cy="${y}" r="3"/>`;
  });
  return [
    `<svg xmlns="http://www.w3.org/2000/svg" width="${size}" height="${size + header}" viewBox="0 0 ${size} ${size + header}">`,
    '<rect width="100%" height="100%" fill="#ffffff"/>',
    `<text x="${margin}" y="22" font-family="sans-serif" font-size="14" fill="#111111">${escapeXml(title)}</text>`,
    `<polygon points="${path}" fill="none" stroke="#2563eb" stroke-width="1.5"/>`,
    `<g fill="#111111">${dots.join('')}</g>`,
    '</svg>',
  ].join('\n');
}

function escapeXml(text) {
  return String(text).replace(/[<>&"]/g, (ch) => ({ '<': '&lt;', '>': '&gt;', '&': '&amp;', '"': '&quot;' })[ch]);
}
