// Everything the first screen does not need: the query, the column names, the benchmark, the theme switch, copying.
import { ZONES, SUMS, RUN } from './facts.js'
// After the first picture is on the screen.
requestAnimationFrame(() => setTimeout(() => {
const $ = (s, e = document) => e.querySelector(s), $$ = (s, e = document) => [...e.querySelectorAll(s)], root = document.documentElement, scene = window.scene

// The query -----------------------------------------------------------------
const MONTH = ['Jan', 'Feb', 'Mar'], date = d => new Date(Date.UTC(2026, 0, 1 + d)), iso = d => date(d).toISOString().slice(0, 10), nice = d => `${date(d).getUTCDate()} ${MONTH[date(d).getUTCMonth()]}`
const week = $('#week'), map = $('#map')
map.append(...ZONES.map(() => document.createElement('i')))
let mode = 'week'
function ask() {
  const from = +week.value, to = from + 6
  const [open, sql, sum, why] = {
    week: () => [new Set(ZONES.flatMap(([a, b], g) => a <= to && b >= from ? [g] : [])), `SELECT sum(amount) FROM events\nWHERE day BETWEEN <b>'${iso(from)}'</b>\n          AND <b>'${iso(to)}'</b>`, SUMS[from], 'The table is sorted by day, so a week sits in a few neighbours.'],
    user: () => [new Set([...ZONES.keys()].filter(g => g >= 1 && g <= 29)), `SELECT sum(amount) FROM events\nWHERE user_id = <b>77</b>`, 262.17, 'Sorting by day does not help here. User 77 turns up in 6 granules, from the 2nd to the 30th, and all 29 between are opened.'],
    total: () => [new Set(), `SELECT sum(amount) FROM events`, 9427755.89, 'Every granule has its sum written beside it. Adding those up opens nothing.'],
  }[mode]()
  $('#sql').innerHTML = sql; $('#opened').textContent = open.size; $('#sum').textContent = sum.toLocaleString('en-US', { minimumFractionDigits: 2 }); $('#why').textContent = why
  week.setAttribute('aria-valuetext', `${nice(from)} to ${nice(to)}`); $('#span').textContent = `${nice(from)} – ${nice(to)}`
  $('#drag').classList.toggle('off', mode !== 'week'); week.disabled = mode !== 'week'
  ;[...map.children].forEach((el, g) => el.classList.toggle('on', open.has(g)))
  scene?.open(open)
}
week.addEventListener('input', ask)
$$('[name=q]').forEach(b => b.addEventListener('change', () => { mode = b.value; ask() }))
ask()

// Names on the stage --------------------------------------------------------
if (scene) {
  const box = $('.labels'), cols = $$('.col'), ends = $$('.end'), lines = cols.map(c => c.querySelector('i')), size = [], want = [], tops = [], at = []; let was = ''
  const read = () => { cols.concat(ends).forEach((e, i) => { size[i] = [e.offsetWidth, e.offsetHeight] }) }
  const put = (el, x, y) => { el.style.transform = `translate(${x.toFixed(1)}px,${y.toFixed(1)}px)` }
  scene.name((p, k, where, colX, rowY, wide, bounds) => {
    const now = Math.abs(p - 2) < .24 ? 'cols' : p > 2.76 ? 'ends' : ''
    if (now !== was) { was = now; box.classList.toggle('on', !!now); cols.forEach(e => { e.style.display = now === 'cols' ? '' : 'none' }); ends.forEach(e => { e.style.display = now === 'ends' ? '' : 'none' }); if (now) read() }
    if (now === 'cols') {
      const W = box.clientWidth, b = bounds[2], cx = k[10], n = cols.length
      let top = 1e9
      for (let c = 0; c < n; c++) { let x = 0, y = 1e9; for (const z of [-.75, .75]) { const q = where(colX[c], rowY[0] + .04, z, 0); if (q[1] < y) { y = q[1]; x = q[0] } } want[c] = x; tops[c] = y; top = Math.min(top, y) }
      // The names stand on one line above the highest point any turn can reach; each is moved aside just enough to clear the next.
      const line = Math.max(6, k[11] - b.up - 12 - size[0][1]), order = [...want.keys()].sort((a, c) => want[a] - want[c]), gap = 14
      let edge = Math.max(12, cx - b.x - 30)
      for (const c of order) { at[c] = Math.max(edge, want[c] - size[c][0] / 2); edge = at[c] + size[c][0] + gap }
      edge = Math.min(W - 12, cx + b.x + 40); for (const c of [...order].reverse()) { at[c] = Math.min(at[c], edge - size[c][0]); edge = at[c] - gap }
      for (let c = 0; c < n; c++) { put(cols[c], at[c], line); const x0 = Math.min(size[c][0] - 2, Math.max(1, want[c] - at[c])), dx = want[c] - at[c] - x0, dy = Math.max(4, tops[c] - line - size[c][1] - 2); lines[c].style.transform = `translate(${x0.toFixed(1)}px,2px) skewX(${(Math.atan2(dx, dy) * 57.296).toFixed(2)}deg) scaleY(${dy.toFixed(1)})` }
    } else if (now === 'ends') {
      const b = bounds[3]; ends.forEach((e, i) => { const y = where(0, rowY[i ? rowY.length - 1 : 0], 0, i ? rowY.length - 1 : 0)[1]; put(e, k[10] + b.x + 8, y) })
    }
  })
}

// Speed ---------------------------------------------------------------------
const film = d => { const s = [.17, 1.75, 2.15], a = [.93, .885, .835], c = [.075, .0008, .0015]; return `rgb(${a.map((p, i) => { const v = p * Math.exp(-s[i] * d) + c[i] * (1 - Math.exp(-d)); return Math.round(255 * (v <= .0031308 ? 12.92 * v : 1.055 * v ** (1 / 2.4) - .055)) }).join(' ')})` }
const bars = $$('.bar'), order = RUN.map((_, i) => i).sort((a, b) => RUN[b][1] - RUN[a][1]), pick = $('#pick'), ms = v => v >= 1e6 ? (v / 1e6).toFixed(2) + ' s' : v >= 1e4 ? Math.round(v / 1e3) + ' ms' : (v / 1e3).toFixed(1) + ' ms'
const LANES = [2, 1, 0] // Blood, Rust with its cache, Rust without: columns of RUN
RUN.forEach((_, q) => pick.append(new Option(`Q${q}`, q)))
function show(q) { pick.value = q; $$('.bar i').forEach(c => c.classList.toggle('on', +c.dataset.q === q)); LANES.forEach((l, e) => $(`#p${e}`).textContent = ms(RUN[q][l])) }
show(16)
new IntersectionObserver((es, io) => { if (!es[0].isIntersecting) return; io.disconnect(); const q = +pick.value
  bars.forEach((bar, e) => bar.append(...order.map(q => { const c = document.createElement('i'), t = RUN[q][LANES[e]]; c.dataset.q = q; c.style.cssText = `flex-grow:${t};background:${film(.55 + t / 1e6 * 4.4)}`; return c }))); show(q) }, { rootMargin: '1200px' }).observe($('.bars'))
$('.bars').addEventListener('pointerover', e => { if (e.pointerType === 'mouse' && e.target.dataset.q) show(+e.target.dataset.q) })
$('.bars').addEventListener('click', e => { if (e.target.dataset.q) show(+e.target.dataset.q) })
pick.addEventListener('change', () => show(+pick.value))
const total = [2.87, 6.69, 12.97], go = $('#go'), clocks = $$('.clock')
let run = 0
go.addEventListener('click', () => {
  cancelAnimationFrame(run); const t0 = performance.now(); go.textContent = 'Running'
  const tick = now => {
    const t = Math.max(0, now - t0) / 1000
    bars.forEach((b, e) => { b.style.setProperty('--run', Math.min(1, t / total[e])); clocks[e].textContent = Math.min(t, total[e]).toFixed(2) })
    if (t < total[2]) run = requestAnimationFrame(tick); else go.textContent = 'Run again'
  }
  run = requestAnimationFrame(tick)
})
go.style.minWidth = go.offsetWidth + 'px'

// Light and dark -----------------------------------------------------------
const lamp = $('#lamp'), night = matchMedia('(prefers-color-scheme: dark)'), isDark = () => root.dataset.theme ? root.dataset.theme === 'dark' : night.matches
function light() { const d = isDark(); lamp.textContent = d ? 'Light' : 'Dark'; lamp.setAttribute('aria-label', `Switch to ${d ? 'light' : 'dark'} mode`); $$('meta[name=theme-color]').forEach(m => { m.content = d ? '#140405' : '#f7f2ec' }); $$('img.pic').forEach(i => { i.src = `img/${i.dataset.n}${d ? 'd' : ''}.webp` }); window.scene?.dark(d) }
// Page and stack change in the same frame; where the browser can, it dissolves one whole picture into the other.
lamp.addEventListener('click', () => {
  const flip = () => { root.dataset.theme = isDark() ? 'light' : 'dark'; try { localStorage.setItem('starlight-theme', root.dataset.theme) } catch {} light() }
  if (document.startViewTransition && !matchMedia('(prefers-reduced-motion: reduce)').matches) document.startViewTransition(flip); else flip()
})
night.addEventListener('change', light)
// The docs write the same key. Back button and other tabs: this page does not reload, so read it again.
const sync = () => { let t; try { t = localStorage.getItem('starlight-theme') } catch {} if (t) root.dataset.theme = t; else delete root.dataset.theme; light() }
addEventListener('pageshow', e => { if (e.persisted) sync() })
addEventListener('storage', e => { if (e.key === 'starlight-theme') sync() })
if (!root.classList.contains('live')) light()

// Safari shows the root colour below the page and behind its toolbar.
new IntersectionObserver(([e]) => root.classList.toggle('end', e.isIntersecting)).observe($('footer'))

// Copy ----------------------------------------------------------------------
$$('.copy').forEach(b => b.addEventListener('click', async () => {
  const text = $('#' + b.dataset.of).textContent
  let ok = true
  try { await navigator.clipboard.writeText(text) } catch {
    const t = document.createElement('textarea'); t.value = text; t.style.cssText = 'position:fixed;top:0;opacity:0'; t.readOnly = true; document.body.append(t); t.select(); t.setSelectionRange(0, text.length)
    ok = document.execCommand('copy'); t.remove(); b.focus({ preventScroll: true })
  }
  b.textContent = ok ? 'Copied' : 'Select it by hand'; setTimeout(() => { b.textContent = 'Copy' }, 1600)
}))
document.fonts.ready.then(() => scene?.resize())
performance.mark('wired')
}))
