// build-landing.mjs: src/landing/ -> public/index.html + public/fonts/ + public/icon.svg
// Single-response critical path: first-screen text, fonts, CSS, and WebGL renderer inline in index.html.
import { build, transform } from 'esbuild';
import fs from 'node:fs';
import path from 'node:path';

const root = path.join(import.meta.dirname, '..');
process.chdir(root);

const read = (f) => fs.readFileSync(path.join('src/landing', f), 'utf8');
const b64 = (f) => fs.readFileSync(`src/landing/fonts/${f}.woff2`).toString('base64');

// Strip comments and excess whitespace from GLSL template literals in gl.js.
const glsl = {
  name: 'glsl',
  setup(b) {
    b.onLoad({ filter: /gl\.js$/ }, async (a) => ({
      contents: fs
        .readFileSync(a.path, 'utf8')
        .replace(/= (?:IN \+ )?`[\s\S]*?`/g, (s) =>
          s
            .replace(/\/\/.*$/gm, '')
            .replace(/\s+/g, ' ')
            .replace(/ ?([{}();,=+\-*/<>?:]) ?/g, '$1'),
        ),
    }));
  },
};

const js = async (f) =>
  (
    await build({
      entryPoints: [path.join('src/landing', f)],
      bundle: true,
      minify: true,
      format: 'iife',
      target: 'es2022',
      write: false,
      plugins: [glsl],
      define: { __BASE__: '0.35' },
    })
  ).outputFiles[0].text
    .trim()
    .replace(/<\/script/g, '<\\/script');

fs.mkdirSync('public/fonts', { recursive: true });
fs.mkdirSync('public/img', { recursive: true });

// One stable name per font: the landing page and the docs (src/styles/starlight.css) share the files.
for (const f of fs.readdirSync('public/fonts')) if (f.endsWith('.woff2')) fs.rmSync(path.join('public/fonts', f));
for (const n of ['imbue', 'piazzolla', 'redhatmono']) fs.copyFileSync(`src/landing/fonts/${n}.woff2`, `public/fonts/${n}.woff2`);

const css = async (f) =>
  (
    await transform(
      read(f)
        .replace('{{dark}}', () => read('dark.css'))
        .replace(/{{(\w+)}}/g, (_, n) => b64(n)),
      { loader: 'css', minify: true, target: ['safari16', 'chrome110', 'firefox115'] },
    )
  ).code.trim();

let page = read('page.html');
const parts = {
  'head.js': read('head.js').trim(),
  'lamp.js': read('lamp.js'),
  'fonts.js': read('fonts.js').trim(),
  'first.css': await css('first.css'),
  'rest.css': await css('rest.css'),
  'first.js': await js('first.js'),
  'more.js': await js('more.js'),
};
for (const [k, v] of Object.entries(parts)) page = page.replace(`{{${k}}}`, () => v);
page = page.replace(
  /<pre[\s\S]*?<\/pre>|<script[\s\S]*?<\/script>|<style[\s\S]*?<\/style>|>\s+</g,
  (s) => (/^>\s/.test(s) ? (s.includes('\n') ? '><' : '> <') : s),
);

fs.writeFileSync('public/index.html', page);
fs.copyFileSync('src/landing/icon.svg', 'public/icon.svg');
console.log(`Built public/index.html (${page.length} bytes)`);
