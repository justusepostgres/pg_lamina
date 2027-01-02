import { renderer } from './gl.js'

// The five columns of `events` and what each takes on disk, in bytes.
const SIZE = [1419, 595808, 247891, 3146781, 744243], COLS = 5, N = 32
const WIDTH = 3.2, DEEP = 1.5, H = 2.3 / N, PULL = .34, TIP = .09, FAR = 9.4, SHADE = .85
const wide = SIZE.map(c => Math.max(.06, WIDTH * c / 4736142))
const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x)), mix = (a, b, t) => a + (b - a) * t, ease = t => t * t * (3 - 2 * t)

// One key per step. gx, gy: gaps between columns and granules; focus: columns the query does not name go away;
// run: how far opened granules come out; slim: thickness of a sheet; twist: how far each lies turned against the next.
// u, sx, sy: size of one unit and the centre, in px. These are not written down but found: see fit().
const NAMES = ['gx', 'gy', 'focus', 'run', 'yaw', 'pitch', 'slim', 'round', 'twist', 'u', 'sx', 'sy']
const KEYS = [
  [0, -.016, 0, 0, -.22, .42, .36, .96, .044],
  [0, 0, 0, 0, .55, .33, 1, .4, 0],
  [.3, 0, 0, 0, .26, .32, 1, .5, 0],
  [.12, .02, 1, 1, .62, .28, .7, .96, 0],
].map(k => Float64Array.from([...k, 100, 0, 0]))
const GX = 0, GY = 1, FOCUS = 2, RUN = 3, YAW = 4, PITCH = 5, SLIM = 6, ROUND = 7, TWIST = 8, U = 9, SX = 10, SY = 11

export function stage(canvas, wrap, title) {
  const r = renderer(canvas, COLS * N)
  if (!r) return null
  const D = r.data, k = new Float64Array(NAMES.length), vp = new Float32Array(16), view = new Float32Array(9), eye = new Float32Array(3)
  const opened = new Uint8Array(N), colX = new Float64Array(COLS), colD = new Float64Array(COLS), rowY = new Float64Array(N), pull = new Float64Array(N), fill = new Float64Array(N).fill(1)
  const turn = new Float64Array(N), speed = new Float64Array(N)
  const s = { vp, view, eye, dark: 0, slosh: .026, time: 0, round: 1, x: 0, y: 0, unit: 1, midx: 0, midy: 0, tx: 0, ty: 0, tw: 0, th: 0 }
  let W = 1, Hh = 1, S = 1, scale = 1, cut = [8, 8, 8, 8], p = 0, shown = 0, visible = true, last = 0, raf = 0, slow = 0, hand = 0, tip = 0, tipTo = 0, aim = 0, aimTo = 0, drag = null, touched = false, bare = false, bounds = [], word = null
  let labels = null

  // How much room a step needs when the stack is turned all the way round and tipped as far as it goes:
  // the outline of a cylinder about its axis, in px for a unit of 1 px. So no drag can ever carry it over the text.
  function outline(key) {
    const paired = key[FOCUS], full = paired ? wide[0] + wide[4] + .28 : WIDTH + key[GX] * 4, R = Math.hypot(full / 2, DEEP / 2 + (paired ? PULL : 0)), t = N / 2 * (H + key[GY])
    let x = 0, y0 = 9, y1 = -9
    for (const e of [-TIP, TIP]) { const sn = Math.sin(key[PITCH] + e), cs = Math.cos(key[PITCH] + e)
      for (let i = 0; i < 24; i++) for (const y of [-t, t]) { const a = i / 24 * 6.2832, z = R * Math.cos(a), g = FAR / (FAR - y * sn - z * cs), Y = (y * cs - z * sn) * g; x = Math.max(x, Math.abs(R * Math.sin(a) * g)); y0 = Math.min(y0, Y); y1 = Math.max(y1, Y) } }
    return { x, y0, y1 }
  }
  // Largest size at which the outline fits the free box [left, top, right, bottom].
  function fit(i, [l, t, rr, b]) {
    const o = outline(KEYS[i]), u = Math.min((rr - l) / 2 / o.x, (b - t) / (o.y1 - o.y0), 260)
    KEYS[i][U] = u; KEYS[i][SX] = (l + rr) / 2; KEYS[i][SY] = (t + b) / 2 + (o.y1 + o.y0) / 2 * u; bounds[i] = { x: o.x * u, up: o.y1 * u, down: -o.y0 * u, u }
  }
  function key(q) { const i = Math.min(2, Math.floor(q)), t = ease(clamp((q - i - .26) / .48)), a = KEYS[i], b = KEYS[i + 1]; for (let j = 0; j < k.length; j++) k[j] = mix(a[j], b[j], t); k[U] = a[U] * (b[U] / a[U]) ** t }

  // The sheets lie in something thick: each drags the next along, so a turn runs down the stack as a wave.
  function swing(dt) {
    const n = Math.max(1, Math.ceil(dt * 300)), h = dt / n, home = p > .4 && !drag ? 9 : 0
    for (let j = 0; j < n; j++) {
      if (drag) { speed[0] += ((hand - turn[0]) / dt - speed[0]) * .4; turn[0] += (hand - turn[0]) / (n - j) }
      for (let g = drag ? 1 : 0; g < N; g++) {
        const up = g ? g - 1 : g, dn = g < N - 1 ? g + 1 : g
        speed[g] += h * (2600 * (turn[up] + turn[dn] - 2 * turn[g]) + 34 * (speed[up] + speed[dn] - 2 * speed[g]) - (1.9 + home * .5) * speed[g] - home * turn[g])
      }
      for (let g = drag ? 1 : 0; g < N; g++) turn[g] += h * speed[g]
    }
    let m = 0; for (let g = 0; g < N; g++) m = Math.max(m, Math.abs(speed[g]), Math.abs(turn[g] - turn[g ? g - 1 : 0]) * 20)
    if (m < .004) { speed.fill(0); if (home && Math.abs(turn[0]) < .003) turn.fill(0); else if (home) return 1; else turn.fill(turn[0]) ; return 0 }
    return m
  }
  let moved = 0
  const to = (a, i, want, f) => { const d = (want - a[i]) * f; a[i] = Math.abs(want - a[i]) < 1e-5 ? want : a[i] + d; if (Math.abs(d) > moved) moved = Math.abs(d) }
  function lay(dt, snap) {
    moved = 0
    const a1 = snap ? 1 : 1 - Math.exp(-dt / .1), a2 = snap ? 1 : 1 - Math.exp(-dt / .13), away = clamp(k[FOCUS] * 2 - 1), full = WIDTH0 + k[GX] * 4, pair = ease(clamp(k[FOCUS] * 1.6 - .3)), gone = 1 - clamp(k[FOCUS] * 2.2)
    let x = -full / 2
    for (let c = 0; c < COLS; c++) { const w = wide[c], used = c === 0 || c === 4, cx = x + w / 2; x += w + k[GX]
      to(colX, c, used ? mix(cx, (c ? wide[0] / 2 + .05 : -(wide[4] + .1) / 2 - .05) * 1.3, pair) : cx + (c === 3 ? .9 : -1.1) * away, a1); to(colD, c, used ? 1 : gone, a1) }
    for (let g = 0; g < N; g++) { to(rowY, g, (N / 2 - .5 - g) * (H + k[GY]), a1); to(pull, g, opened[g] ? k[RUN] * PULL : 0, a2); to(fill, g, opened[g] ? 1 : 1 - k[RUN], snap ? 1 : 1 - Math.exp(-dt / (.16 + g % 5 * .035))) }
    for (let c = 0, o = 0; c < COLS; c++) { const used = c === 0 || c === 4
      for (let g = 0; g < N; g++, o += 9) { D[o] = colX[c]; D[o + 1] = rowY[g]; D[o + 2] = used ? pull[g] : 0; D[o + 3] = used ? fill[g] : 1; D[o + 4] = wide[c] / 2; D[o + 5] = H / 2 * k[SLIM]; D[o + 6] = DEEP / 2; D[o + 7] = colD[c]; D[o + 8] = turn[g] + k[TWIST] * (g - N / 2 + .5) } }
    return moved / Math.max(dt, .004)
  }
  const WIDTH0 = wide.reduce((a, b) => a + b)

  function camera() {
    const yaw = k[YAW] + aim, pitch = k[PITCH] + tip, sy = Math.sin(yaw), cy = Math.cos(yaw), sp = Math.sin(pitch), cp = Math.cos(pitch)
    const X = [cy, 0, -sy], Y = [-sp * sy, cp, -sp * cy], Z = [sy * cp, sp, cy * cp], f = k[U] * FAR
    const a = 2 * f / W, b = 2 * f / Hh, near = FAR * .4, far = FAR * 1.8, c = (far + near) / (near - far), d = 2 * far * near / (near - far), mx = k[SX] / W * 2 - 1, my = 1 - k[SY] / Hh * 2
    for (let i = 0; i < 3; i++) { vp[i * 4] = a * X[i] - mx * Z[i]; vp[i * 4 + 1] = b * Y[i] - my * Z[i]; vp[i * 4 + 2] = c * Z[i]; vp[i * 4 + 3] = -Z[i]; view[i * 3] = X[i]; view[i * 3 + 1] = Y[i]; view[i * 3 + 2] = Z[i]; eye[i] = Z[i] * FAR }
    vp[12] = mx * FAR; vp[13] = my * FAR; vp[14] = d - c * FAR; vp[15] = FAR
  }
  const spot = [0, 0]
  function where(x0, y, z0, g) { const t = turn[g] + k[TWIST] * (g - N / 2 + .5), x = x0 * Math.cos(t) + z0 * Math.sin(t), z = z0 * Math.cos(t) - x0 * Math.sin(t), w = vp[3] * x + vp[7] * y + vp[11] * z + vp[15]; spot[0] = ((vp[0] * x + vp[4] * y + vp[8] * z + vp[12]) / w + 1) / 2 * W; spot[1] = (1 - (vp[1] * x + vp[5] * y + vp[9] * z + vp[13]) / w) / 2 * Hh; return spot }

  function paint() {
    camera()
    const u = k[U] * S; s.unit = u; s.midx = k[SX] * S; s.midy = (Hh - k[SY]) * S; s.round = k[ROUND]
    s.x = Math.round(s.midx - cut[0] / 2); s.y = Math.round(s.midy - cut[2])
    // The title is page text. Where the stack lies over it the glass shows it bent, so it needs to know where it is.
    const up = scrollY - top0; s.tw = word && !bare && word.y - up + word.h > 0 && up < Hh ? word.w * S : 0
    if (s.tw) { s.tx = word.x * S; s.th = word.h * S; s.ty = (Hh - (word.y - up) - word.h) * S }
    r.draw(s)
  }
  let top0 = 0
  function frame(now) {
    raf = 0
    if (!visible || document.hidden) { last = 0; return }
    const gap = last ? now - last : 16, dt = Math.min(.04, gap / 1000); last = now
    // Too slow for this device: draw fewer pixels.
    if (gap > 24 && gap < 60) slow++; else slow = Math.max(0, slow - .5)
    if (slow > 14 && scale > .5) { scale *= .8; slow = 0; resize(true) }
    if (!touched) shown = p
    shown += (p - shown) * (1 - Math.exp(-dt / .085)); if (Math.abs(p - shown) < .0004) shown = p
    aim += (aimTo - aim) * (1 - Math.exp(-dt / .25)); if (p > .4 && !drag) tipTo *= Math.exp(-dt / .8); tip += (tipTo - tip) * (1 - Math.exp(-dt / .09))
    key(shown); const w = swing(dt), m = lay(dt, !touched && !drag)
    const calm = .026, sl = clamp(m * .012 + w * .03, calm, .1); s.slosh += (sl - s.slosh) * (1 - Math.exp(-dt / .5)); s.time += dt * clamp(s.slosh * 30, 0, 2)
    paint(); labels && labels(shown, k, where, colX, rowY, wide, bounds)
    if (m > .003 || w || shown !== p || Math.abs(aimTo - aim) > .0005 || Math.abs(tipTo - tip) > .0005 || s.slosh > .0272) wake(); else last = 0
  }
  const wake = () => { if (!raf) raf = requestAnimationFrame(frame) }

  // The free boxes come from the text itself: beside it when wide, above it when tall.
  function measure() {
    const o = wrap.getBoundingClientRect(), w = title.getBoundingClientRect(), tall = W < 900 && W / Hh < .95; 
    const st = wrap.parentElement.getBoundingClientRect(); top0 = st.top + scrollY
    word = { x: w.left - o.left, y: w.top - st.top, w: w.width, h: w.height, px: parseFloat(getComputedStyle(title).fontSize) }
    const base = word.y + word.h * .5 + word.px * BASE, lift = word.px * .12, side = Math.max(12, (W - 1320) / 2)
    wrap.querySelectorAll('.say').forEach((e, i) => {
      if (i > 3) return
      const q = e.getBoundingClientRect(), t = q.top - o.top, right = q.right - o.left
      const head = i === 2 ? 74 : 14, edge = i === 3 ? 66 : 12
      if (tall) fit(i, i ? [edge, head, W - edge, t - 10] : [10, word.y + word.px * .915, W - 10, t - 4])
      else { const l = right + Math.min(40, W * .03), under = word.x + word.w > l + 40; fit(i, i ? [l, Math.max(head, Hh * .06), W - Math.max(edge, side), Hh * .95] : [l - (under ? W * .02 : 0), under ? base - lift : 48, W - side, Hh - 12]) }
    })
    for (let i = 0; i < 4; i++) if (!bounds[i]) { KEYS[i].set(KEYS[0].subarray(U), U); bounds[i] = bounds[0] }
  }
  function words() {
    const c = document.createElement('canvas'), x = c.getContext('2d', { alpha: false }); c.width = Math.ceil(word.w * S); c.height = Math.ceil(word.h * S); x.scale(c.width / word.w, c.height / word.h)
    const cs = getComputedStyle(title); x.font = `${cs.fontWeight} ${cs.fontSize} ${cs.fontFamily}`; x.fontKerning = 'normal'; x.fillStyle = '#fff'; x.fillText(title.textContent, 0, word.h * .5 + word.px * BASE); r.words(c)
  }
  // Two parts, so that the later steps arriving (or their fonts) never touch what the first screen shows.
  let old = '', rest = ''
  // Buffers for the largest step: width, above the axis, below it, and how far a shadow reaches.
  const by8 = v => Math.ceil(v * S / 8) * 8, most = f => Math.max(...bounds.map(f))
  const room = () => [by8(2 * most(b => b.x) + 6), by8(most(b => b.up) + 3), by8(most(b => b.down) + 3), by8(SHADE * most(b => b.u))]
  function alloc() { cut = room(); r.size(Math.round(W * S), Math.round(Hh * S), cut[0], cut[1] + cut[2], cut[3]) }
  const later = window.requestIdleCallback || (f => setTimeout(f, 200))
  function resize(force) {
    const w = wrap.clientWidth, h = wrap.clientHeight, dpr = devicePixelRatio || 1; if (!w || !h) return
    W = w; Hh = h; measure()
    const sum = (...K) => K.flatMap(q => [q[U], q[SX], q[SY]]).map(v => v.toFixed(1)).join(), top = [w, h, dpr, scale, word.x, word.y, word.w, sum(KEYS[0])].join(), low = sum(KEYS[1], KEYS[2], KEYS[3])
    if (top !== old || force === true) {
      old = top; rest = low
      // Four samples a pixel do the edges, so two pixels per CSS pixel are plenty; a 1x screen gets 1.5.
      S = clamp(dpr, 1.5, 2) * scale
      alloc(); words()
    } else if (low !== rest) { rest = low; if (shown === 0) { later(() => { if (room().join() !== cut.join()) { alloc(); paint() } }, { timeout: 900 }); return } alloc() } else return
    key(shown); if (!touched) lay(0, true); paint(); labels && labels(shown, k, where, colX, rowY, wide, bounds)
  }

  const hold = canvas, first = () => { touched = true }
  hold.addEventListener('pointerdown', e => { if (e.button) return; first(); drag = { x: e.clientX, y: e.clientY }; hand = turn[0]; hold.setPointerCapture(e.pointerId); wake() })
  hold.addEventListener('pointermove', e => {
    if (!drag) { if (e.pointerType === 'mouse') { aimTo = (e.clientX / innerWidth - .5) * .2; wake() } return }
    const q = 5 / Math.max(W, 700); hand += (e.clientX - drag.x) * q; if (e.pointerType === 'mouse') tipTo = clamp(tipTo + (e.clientY - drag.y) * q * .5, -TIP, TIP); drag.x = e.clientX; drag.y = e.clientY; wake()
  })
  const up = () => { drag = null; speed[0] = clamp(speed[0], -14, 14); wake() }
  hold.addEventListener('pointerup', up); hold.addEventListener('pointercancel', up)
  for (const t of ['wheel', 'touchstart', 'keydown', 'pointerdown']) addEventListener(t, first, { passive: true, once: true, capture: true })
  new IntersectionObserver(([e]) => { visible = e.isIntersecting; last = 0; if (visible) wake() }).observe(wrap)
  document.addEventListener('visibilitychange', () => { last = 0; if (!document.hidden) wake() })
  new ResizeObserver(() => resize()).observe(wrap)
  canvas.addEventListener('webglcontextlost', e => { e.preventDefault(); visible = false; wrap.dispatchEvent(new Event('lost')) })
  return {
    resize, wake, busy: () => !!raf, once: () => frame(performance.now()), moved: first,
    dark(on) { s.dark = +on; if (old) paint() }, to(q) { p = q; if (!touched && Math.abs(q - shown) > 0) shown = q; wake() }, open(set) { for (let g = 0; g < N; g++) opened[g] = +set.has(g); if (p > 2) first(); wake() },
    name(f) { labels = f; f(shown, k, where, colX, rowY, wide, bounds) }, bare(on) { bare = on; title.style.visibility = on ? 'hidden' : ''; paint() },
  }
}
// Imbue: distance of the baseline below the middle of its line, in em.
const BASE = __BASE__
