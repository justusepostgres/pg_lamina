// Runs while the page is still arriving, right after the first screen: the stack is drawn before anything is shown.
import { stage } from './stage.js'
const root = document.documentElement, pin = document.querySelector('#pin'), track = document.querySelector('#stage'), title = document.querySelector('h1')
let beats = [], on = -1, scene = null
function scroll() {
  if (!root.classList.contains('live')) return
  const q = Math.min(3, Math.max(0, -track.getBoundingClientRect().top / pin.clientHeight)); scene.to(q)
  if (beats.length < 4) beats = [...document.querySelectorAll('.beat')]
  const now = Math.round(q), o = Math.min(1, Math.max(0, (.5 - Math.abs(q - now)) * 9))
  if (on !== now) { beats[on]?.classList.remove('on'); beats[now]?.classList.add('on'); on = now }
  if (beats[now] && beats[now].o !== o) beats[now].style.opacity = beats[now].o = o
}
const stop = () => { root.classList.remove('live'); window.scene = scene = null; removeEventListener('scroll', scroll); document.querySelectorAll('.beat').forEach(b => b.removeAttribute('style')) }
if (root.classList.contains('live')) try {
  scene = stage(document.querySelector('#blood'), pin, title)
  if (!scene) throw 0
  scene.dark(root.dataset.theme ? root.dataset.theme === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches, true)
  scene.resize(); pin.addEventListener('lost', stop); addEventListener('scroll', scroll, { passive: true }); scroll(); window.scene = scene
} catch (e) { stop() }
matchMedia('(prefers-reduced-motion: reduce)').addEventListener('change', () => location.reload())
