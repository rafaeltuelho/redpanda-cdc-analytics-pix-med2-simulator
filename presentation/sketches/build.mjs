// node build.mjs <lang> <outRoot>  : fills {{layer}} placeholders in src/<lang>/*.html
import { readFileSync, writeFileSync, readdirSync } from 'node:fs';
const [lang, outRoot] = process.argv.slice(2);
const L = JSON.parse(readFileSync(new URL('./layers.json', import.meta.url)));
const dir = new URL(`./src/${lang}/`, import.meta.url);
const ids = [];
for (const f of readdirSync(dir).filter(f => f.endsWith('.html'))) {
  let s = readFileSync(new URL(f, dir), 'utf8');
  s = s.replace(/\{\{([\w.]+)\}\}/g, (_, k) => { if (!(k in L)) throw new Error('missing ' + k); return L[k]; });
  writeFileSync(`${outRoot}/project/slides/${f}`, s);
  ids.push(f.replace('.html', ''));
  const svgs = [...s.matchAll(/<svg[\s\S]*?<\/svg>/g)].map(m => m[0].length);
  console.log(f, (s.length / 1024).toFixed(1) + ' KB, max svg ' + (Math.max(...svgs) / 1024).toFixed(1) + ' KB');
}
