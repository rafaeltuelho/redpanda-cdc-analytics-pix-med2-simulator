// Generates Excalidraw-style SVG layers (paths only) for the intro slides.
// Output: layers.json { "<slide>.<layer>": "<svg inner markup>" }
import rough from 'roughjs';
import { writeFileSync } from 'node:fs';

const gen = rough.generator();
let seed = 7;
const INK = '#1e1e1e', RED = '#e03131', BLUE = '#1971c2', GRAY = '#868e96';
const F = { blue: '#a5d8ff', yellow: '#ffec99', red: '#ffc9c9', violet: '#d0bfff', green: '#b2f2bb', gray: '#e9ecef', white: '#ffffff', orange: '#ffd8a8' };

const r1 = n => Math.round(n * 10) / 10;
const compact = d => d.replace(/-?\d+\.\d+/g, m => String(r1(parseFloat(m))));

function out(drawable, o = {}) {
  return gen.toPaths(drawable).map(p => {
    const dash = o.dash && p.fill === 'none' ? ` stroke-dasharray="${o.dash}"` : '';
    const op = o.opacity ? ` opacity="${o.opacity}"` : '';
    return `<path d="${compact(p.d)}" stroke="${p.stroke}" stroke-width="${p.strokeWidth}" fill="${p.fill || 'none'}" stroke-linecap="round" stroke-linejoin="round"${dash}${op}/>`;
  }).join('');
}
const base = (o = {}) => ({ seed: seed++, roughness: 1.1, bowing: 1, stroke: o.stroke || INK, strokeWidth: o.sw || 2.5,
  fill: o.fill, fillStyle: o.fs || 'hachure', hachureGap: o.gap || 9, fillWeight: o.fw || 1.4, hachureAngle: -41, ...(o.extra || {}) });

const rect = (x, y, w, h, o = {}) => out(gen.rectangle(x, y, w, h, base(o)), o);
const rrect = (x, y, w, h, r, o = {}) => out(gen.path(
  `M${x + r} ${y} L${x + w - r} ${y} Q${x + w} ${y} ${x + w} ${y + r} L${x + w} ${y + h - r} Q${x + w} ${y + h} ${x + w - r} ${y + h} L${x + r} ${y + h} Q${x} ${y + h} ${x} ${y + h - r} L${x} ${y + r} Q${x} ${y} ${x + r} ${y} Z`, base(o)), o);
const ell = (cx, cy, w, h, o = {}) => out(gen.ellipse(cx, cy, w, h, base(o)), o);
const line = (x1, y1, x2, y2, o = {}) => out(gen.line(x1, y1, x2, y2, base(o)), o);
const path = (d, o = {}) => out(gen.path(d, base(o)), o);
const poly = (pts, o = {}) => out(gen.polygon(pts, base(o)), o);

function head(tx, ty, fx, fy, o) { // excalidraw-style two-stroke arrowhead at (tx,ty) coming from (fx,fy)
  const a = Math.atan2(ty - fy, tx - fx), L = o.hl || 20, s = 0.48;
  return line(tx, ty, tx - L * Math.cos(a - s), ty - L * Math.sin(a - s), o) + line(tx, ty, tx - L * Math.cos(a + s), ty - L * Math.sin(a + s), o);
}
function arrow(x1, y1, x2, y2, o = {}) { return line(x1, y1, x2, y2, o) + head(x2, y2, x1, y1, { ...o, dash: null }); }
function qarrow(x1, y1, cx, cy, x2, y2, o = {}) { // quadratic curve arrow
  return path(`M${x1} ${y1} Q${cx} ${cy} ${x2} ${y2}`, o) + head(x2, y2, cx, cy, { ...o, dash: null });
}
function carrow(x1, y1, c1x, c1y, c2x, c2y, x2, y2, o = {}) {
  return path(`M${x1} ${y1} C${c1x} ${c1y} ${c2x} ${c2y} ${x2} ${y2}`, o) + head(x2, y2, c2x, c2y, { ...o, dash: null });
}

// ---- icons ----
function person(cx, cy, s = 1, o = {}) { // bust icon, ~110s wide, cy = shoulder line
  const fill = o.fill || F.blue;
  const hr = 32 * s;
  let g = path(`M${cx - 56 * s} ${cy + 68 * s} Q${cx - 58 * s} ${cy + 6 * s} ${cx} ${cy + 2 * s} Q${cx + 58 * s} ${cy + 6 * s} ${cx + 56 * s} ${cy + 68 * s} Z`, { fill, ...o });
  g += ell(cx, cy - 36 * s, hr * 2, hr * 2, { fill: F.white, fs: 'solid', ...o, fill2: null });
  if (o.sad) g += path(`M${cx - 11 * s} ${cy - 22 * s} Q${cx} ${cy - 31 * s} ${cx + 11 * s} ${cy - 22 * s}`, { sw: 2 });
  if (o.happy) g += path(`M${cx - 12 * s} ${cy - 30 * s} Q${cx} ${cy - 18 * s} ${cx + 12 * s} ${cy - 30 * s}`, { sw: 2 });
  if (o.shades) { // sunglasses
    g += rrect(cx - 24 * s, cy - 48 * s, 20 * s, 12 * s, 4, { fill: INK, fs: 'solid', sw: 2 });
    g += rrect(cx + 4 * s, cy - 48 * s, 20 * s, 12 * s, 4, { fill: INK, fs: 'solid', sw: 2 });
    g += line(cx - 4 * s, cy - 44 * s, cx + 4 * s, cy - 44 * s, { sw: 2 });
  }
  if (o.dots) { // simple eyes
    g += ell(cx - 10 * s, cy - 42 * s, 5, 5, { fill: INK, fs: 'solid', sw: 1.5 }) + ell(cx + 10 * s, cy - 42 * s, 5, 5, { fill: INK, fs: 'solid', sw: 1.5 });
  }
  return g;
}
function phone(x, y, w, h, o = {}) {
  let g = rrect(x, y, w, h, 12, { fill: F.white, fs: 'solid' });
  g += rect(x + 8, y + 18, w - 16, h - 38, { fill: o.screen || F.blue, gap: 7, sw: 1.8 });
  g += line(x + w / 2 - 8, y + h - 10, x + w / 2 + 8, y + h - 10, { sw: 2 });
  if (o.send) g += arrow(x + 16, y + h / 2, x + w - 16, y + h / 2 - 8, { stroke: RED, sw: 2.5, hl: 12 });
  if (o.check) g += path(`M${x + 18} ${y + h / 2} L${x + w / 2 - 2} ${y + h / 2 + 14} L${x + w - 16} ${y + h / 2 - 16}`, { stroke: BLUE, sw: 3 });
  return g;
}
function bank(x, y, w, h, o = {}) { // classic bank building
  const fill = o.fill || F.blue;
  const roofH = h * 0.28, baseH = h * 0.1;
  let g = poly([[x - 6, y + roofH], [x + w / 2, y], [x + w + 6, y + roofH]], { fill, gap: 8 });
  const top = y + roofH + 8, bot = y + h - baseH - 4, n = 4;
  for (let i = 0; i < n; i++) {
    const cx = x + 16 + i * (w - 32) / (n - 1);
    g += rect(cx - 8, top, 16, bot - top, { fill: F.white, fs: 'solid', sw: 2 });
  }
  g += rect(x - 6, y + h - baseH, w + 12, baseH, { fill, gap: 6 });
  return g;
}
function lock(x, y, s = 1, o = {}) { // x,y top-left of body; ~44s x 54s
  let g = path(`M${x + 9 * s} ${y + 2} L${x + 9 * s} ${y - 12 * s} Q${x + 22 * s} ${y - 32 * s} ${x + 35 * s} ${y - 12 * s} L${x + 35 * s} ${y + 2}`, { stroke: o.stroke || INK, sw: 3 });
  g += rrect(x, y, 44 * s, 34 * s, 5, { fill: o.fill || F.yellow, fs: 'solid', stroke: o.stroke || INK, sw: 2.5 });
  g += ell(x + 22 * s, y + 15 * s, 7 * s, 7 * s, { fill: INK, fs: 'solid', sw: 1.5 });
  return g;
}
function store(x, y, w, h, o = {}) { // shop front with striped awning
  const aw = h * 0.3;
  let g = rect(x, y + aw, w, h - aw, { fill: F.white, fs: 'solid' });
  const n = 4, sw = w / n;
  for (let i = 0; i < n; i++) {
    g += path(`M${x + i * sw} ${y} L${x + (i + 1) * sw} ${y} L${x + (i + 1) * sw} ${y + aw} Q${x + (i + .5) * sw} ${y + aw + 14} ${x + i * sw} ${y + aw} Z`,
      { fill: i % 2 ? F.white : (o.awning || F.red), fs: i % 2 ? 'solid' : 'hachure', gap: 6 });
  }
  g += rect(x + w * 0.58, y + h - (h - aw) * 0.62, w * 0.26, (h - aw) * 0.62, { fill: F.blue, gap: 6, sw: 2 }); // door
  g += rect(x + w * 0.12, y + aw + 16, w * 0.34, (h - aw) * 0.34, { fill: F.blue, gap: 6, sw: 2 }); // window
  return g;
}
function clock(cx, cy, r) {
  return ell(cx, cy, r * 2, r * 2, { fill: F.white, fs: 'solid' }) + line(cx, cy, cx, cy - r * 0.65, { sw: 2.5 }) + line(cx, cy, cx + r * 0.5, cy + r * 0.2, { sw: 2.5 });
}
function cash(x, y) { // stack of notes, ~120x80
  let g = '';
  for (let i = 2; i >= 0; i--) g += rect(x + i * 10, y + i * 12, 100, 52, { fill: F.green, gap: 8, sw: 2 });
  g += ell(x + 50, y + 26, 26, 26, { sw: 2 });
  return g;
}
function check(x, y, s = 1, color = '#2f9e44') { return path(`M${x} ${y} L${x + 14 * s} ${y + 16 * s} L${x + 40 * s} ${y - 18 * s}`, { stroke: color, sw: 4 }); }
function sticky(x, y, w, h) { return rect(x, y, w, h, { fill: F.yellow, gap: 8, sw: 2, fw: 1.2 }); }

const L = {};

// ===================== pix =====================
// host 1664x620
L['pix.payer'] = person(85, 300, 1, { fill: F.blue, dots: true }) + phone(160, 240, 70, 120, { send: true });
L['pix.bankA'] = arrow(244, 300, 344, 300, { stroke: RED, sw: 3 }) + bank(362, 205, 156, 175);
L['pix.bcb'] = rrect(620, 10, 424, 510, 28, { fill: F.violet, gap: 14, sw: 2.5, fw: 1.1 })
  + rrect(660, 132, 344, 132, 16, { fill: F.white, fs: 'solid' })
  + rrect(660, 314, 344, 168, 16, { fill: F.white, fs: 'solid' })
  + arrow(530, 238, 652, 200, { stroke: GRAY, sw: 2.5, dash: '10 9' })
  + arrow(530, 350, 652, 390, { stroke: RED, sw: 3 });
L['pix.bankB'] = arrow(1012, 390, 1134, 350, { stroke: RED, sw: 3 }) + bank(1146, 205, 156, 175);
L['pix.payee'] = arrow(1320, 300, 1420, 300, { stroke: RED, sw: 3 }) + phone(1434, 240, 70, 120, { check: true }) + person(1579, 300, 1, { fill: F.orange, happy: true, dots: true });
L['pix.note'] = sticky(152, 540, 1360, 78);

// ===================== scam =====================
L['scam.victim'] = rrect(10, 6, 330, 150, 18, { fill: F.yellow, gap: 8, sw: 2.5 })
  + path('M120 156 L100 196 L160 156', { fill: F.yellow, fs: 'solid', sw: 2.5 })
  + person(85, 320, 1, { fill: F.blue, sad: true, extra: {} }) + ell(75, 278, 5, 5, { fill: INK, fs: 'solid', sw: 1.5 }) + ell(95, 278, 5, 5, { fill: INK, fs: 'solid', sw: 1.5 })
  + phone(160, 262, 70, 120, { send: true });
L['scam.pay'] = arrow(246, 322, 668, 322, { stroke: RED, sw: 3.5 });
L['scam.seller'] = store(690, 176, 250, 240, { awning: F.red }) + person(990, 380, 0.75, { fill: F.red, shades: true });
L['scam.fan'] = arrow(1060, 330, 1414, 150, { stroke: RED, sw: 3 }) + arrow(1060, 336, 1414, 336, { stroke: RED, sw: 3 }) + arrow(1060, 342, 1414, 516, { stroke: RED, sw: 3 })
  + clock(1150, 196, 32);
L['scam.mules'] = person(1490, 160, 0.78, { fill: F.red }) + person(1490, 346, 0.78, { fill: F.red }) + person(1490, 532, 0.78, { fill: F.red });
L['scam.note'] = sticky(300, 400, 340, 150);

// ===================== med =====================
L['med.victim'] = person(80, 200, 1, { fill: F.blue, dots: true });
L['med.bank1'] = arrow(150, 210, 292, 210, { stroke: INK, sw: 2.8 }) + bank(312, 130, 136, 155);
L['med.bcb'] = arrow(462, 210, 610, 210, { stroke: INK, sw: 2.8 }) + rrect(624, 80, 320, 240, 20, { fill: F.violet, gap: 12, sw: 2.5 });
L['med.bank2'] = arrow(952, 210, 1104, 210, { stroke: INK, sw: 2.8 }) + bank(1122, 130, 136, 155, { fill: F.red });
L['med.mule'] = arrow(1272, 210, 1420, 210, { stroke: INK, sw: 2.8 }) + person(1500, 200, 1, { fill: F.red }) + lock(1560, 236, 1);
L['med.refund'] = carrow(1500, 372, 1400, 600, 200, 600, 84, 392, { stroke: BLUE, sw: 4, hl: 24 });

// ===================== med1 / med2 (shared tree) =====================
function tree(mode) {
  const grayed = mode === 1;
  const g = grayed ? { stroke: GRAY, sw: 2.6, dash: '10 9' } : { stroke: RED, sw: 3 };
  const nodeFill = grayed ? F.gray : F.red;
  let a = person(80, 330, 1, { fill: F.blue, dots: true }) + arrow(150, 330, 356, 330, { stroke: RED, sw: 3.5 }) + person(430, 330, 1, { fill: F.red });
  let b = arrow(500, 300, 748, 172, g) + arrow(500, 334, 748, 334, g) + arrow(500, 368, 748, 492, g)
    + person(820, 150, 0.8, { fill: nodeFill }) + person(820, 330, 0.8, { fill: nodeFill })
    + store(772, 452, 100, 96, { awning: grayed ? F.gray : F.green })
    + arrow(886, 150, 1106, 150, g) + person(1180, 150, 0.8, { fill: nodeFill })
    + arrow(1246, 150, 1424, 150, g) + cash(1440, 116);
  return { a, b };
}
const t1 = tree(1), t2 = tree(2);
L['med1.main'] = t1.a;
L['med1.rest'] = t1.b;
L['med1.lock'] = lock(462, 362, 1);
L['med1.cloud'] = rrect(696, 36, 960, 584, 60, { stroke: GRAY, sw: 2.2, dash: '14 12' });
L['med2.main'] = t2.a;
L['med2.rest'] = t2.b;
L['med2.locks'] = lock(462, 362, 1, { fill: F.blue }) + lock(860, 182, 0.8, { fill: F.blue }) + lock(860, 362, 0.8, { fill: F.blue }) + lock(1220, 182, 0.8, { fill: F.blue })
  + check(884, 506, 0.8);

writeFileSync(new URL('./layers.json', import.meta.url), JSON.stringify(L, null, 0));
for (const [k, v] of Object.entries(L)) console.log(k.padEnd(14), (v.length / 1024).toFixed(1) + ' KB');
