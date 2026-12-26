// The laminae. Every sheet holds the same liquid, so one number per pixel is enough: how much of it the light crossed.
// Pass 1 adds up those path lengths (and the light that leaks out of the cut edges), pass 2 keeps the front surface,
// pass 3 applies Beer–Lambert to the page's light. The first two are multisampled and only as large as the stack;
// the last writes with alpha, so the page behind, title included, stays ordinary HTML.
const BOX = `
layout(location=0) in vec3 p;
layout(location=1) in vec4 a; // centre, fill
layout(location=2) in vec4 b; // half size, density
layout(location=3) in float c; // turned about the stack's axis
uniform mat4 vp; uniform vec3 eye;
out vec3 at; out vec3 ray; flat out vec3 from; flat out vec3 hs; flat out vec3 fdy; flat out vec2 cs; flat out float cutside, open;
void main(){
  cutside=gl_VertexID/12==1?0.:1.;
  open=gl_InstanceID%32==0||a.z>.03?1.:0.; // lies on top, or has been pulled out
  hs=b.xyz; fdy=vec3(a.w,b.w,a.y); cs=vec2(cos(c),sin(c));
  vec3 q=p*b.xyz*step(.01,b.w), w=a.xyz+q;
  // The ray is found in the sheet's own frame, once per corner; between corners it is linear.
  from=vec3(eye.x*cs.x-eye.z*cs.y,eye.y,eye.z*cs.x+eye.x*cs.y)-a.xyz;
  at=q; ray=q-from;
  gl_Position=vp*vec4(w.x*cs.x+w.z*cs.y,w.y,w.z*cs.x-w.x*cs.y,1.);
}`
const IN = `in vec3 at; in vec3 ray; flat in vec3 from; flat in vec3 hs; flat in vec3 fdy; flat in vec2 cs; flat in float cutside, open;`
const DEPTH = IN + `
uniform float small;
out vec4 o;
void main(){
  vec3 rd=normalize(ray), far=(sign(rd)*hs-at)/rd;
  float len=max(0.,min(min(far.x,far.y),far.z)), soft=min(hs.x,hs.y);
  len=len*len/(len+soft*.3);              // the rim is round, so the liquid thins out there
  vec3 q=at+rd*len*.5; vec2 rim=hs.xz-abs(q.xz);
  float edge=mix(-hs.z-.16,hs.z+.16,fdy.x), wet=smoothstep(.13,-.13,q.z-edge);
  float ring=1.+.5*smoothstep(.09,.015,min(rim.x,rim.y));  // a drying film is thickest at its rim
  float uneven=1.+.16*sin(q.x*4.3+fdy.z*31.)*sin(q.z*5.9+fdy.z*47.+q.x*2.);
  // Light travels inside a sheet and leaves at its cut edge.
  vec3 e=abs(at)/hs; float cut=1.-smoothstep(.55,1.,e.y);
  o=vec4((len*9.*ring*uneven*mix(.04,1.,wet)+.05)*fdy.y,cutside*(.35+.65*cut)*fdy.y*mix(.35,1.,wet),0.,1.)*small;
}`
const FRONT = IN + `
uniform mat3 view; uniform float slosh, time, rnd;
out vec4 o;
void main(){
  float r=min(min(hs.x,hs.y),hs.z)*rnd;
  vec3 n=normalize(sign(at)*max(abs(at)-hs+r,0.)+sign(at)*1e-5);
  // Surface tension: each sheet bulges a little and falls off towards its rim.
  vec2 rim=at.xz/hs.xz; float top=step(.5,abs(n.y)); n.xz+=top*rim*rim*rim*.3;
  vec2 w=at.xz+fdy.z; float a=w.x*3.1+w.y*2.3+time, b=w.y*4.7-w.x*1.9+time*1.3;
  n.xz+=slosh*top*vec2(cos(a)*3.1-cos(b)*1.1,cos(a)*2.3+cos(b)*2.8)*.1;
  n=normalize(vec3(n.x*cs.x+n.z*cs.y,n.y,n.z*cs.x-n.x*cs.y));
  // Slivers of the sheets below, seen through the gaps, would flash like mirrors. A short normal says: hardly reflect.
  o=vec4(view*n*mix(.888,1.,max(open,cutside))*.5+.5,1.);
}`
const QUAD = `out vec2 uv; void main(){ vec2 p=vec2(gl_VertexID&1,gl_VertexID>>1)*4.-1.; uv=p*.5+.5; gl_Position=vec4(p,0.,1.); }`
// How much liquid lies between the light and this spot of the page. Soft, so a quarter of the resolution holds all of it.
const SHADE = `
in vec2 uv; out vec4 o;
uniform sampler2D wide; uniform float small, unit, lod; uniform vec2 size;
float soft(vec2 u,float l){ vec2 s=3.2*exp2(l)/size;
  return (textureLod(wide,u,l).r*2.+textureLod(wide,u+vec2(s.x,0),l).r+textureLod(wide,u-vec2(s.x,0),l).r+textureLod(wide,u+vec2(0,s.y),l).r+textureLod(wide,u-vec2(0,s.y),l).r)/6.; }
void main(){ vec2 drop=unit/size; o=vec4(soft(uv+vec2(.11,.2)*drop,lod)*.6+soft(uv+vec2(.2,.36)*drop,lod+1.)*.4,0.,0.,1.); }`
const MIX = `
in vec2 uv; out vec4 o;
uniform sampler2D depth, front, words, shadow; uniform float small, unit, dark; uniform vec2 size, mid, tilt, core; uniform vec4 title;
const vec3 S=vec3(.17,1.75,2.15), SC=vec3(.075,.0008,.0015);
const vec3 PAPER=vec3(.93011,.88792,.83880), NIGHT=vec3(.00699,.00121,.00152);
float box(vec2 p,vec2 c,vec2 h,float e){ vec2 d=smoothstep(h+e,h-e,abs(p-c)); return d.x*d.y; }
float studio(vec3 r){
  float l=.03+.10*smoothstep(-.2,1.,r.y);
  if(r.y>.02){ vec2 p=r.xz/r.y; l+=2.6*box(p,vec2(-.5,.42),vec2(1.1,.1),.06)+1.1*box(p,vec2(-.6,.95),vec2(.9,.2),.08)+.5*box(p,vec2(1.5,.4),vec2(.16,1.1),.08); }
  if(r.x<-.02){ vec2 p=r.yz/-r.x; l+=.7*box(p,vec2(.3,.5),vec2(.9,.14),.06); }
  if(r.x>.02){ vec2 p=r.yz/r.x; l+=.55*box(p,vec2(.2,.7),vec2(1.2,.22),.09); }
  return l;
}
vec3 srgb(vec3 c){ return mix(12.92*c,1.055*pow(max(c,0.),vec3(1./2.4))-.055,step(.0031308,c)); }
float ink(vec2 px){ vec2 t=(px-title.xy)/title.zw; return title.z>0.&&t.x>0.&&t.x<1.&&t.y>0.&&t.y<1.?texture(words,vec2(t.x,1.-t.y)).r:0.; }
void main(){
  vec2 px=uv*size, at=(px-core)/(size-2.*core); bool in_=at==clamp(at,0.,1.);
  vec4 f=in_?textureLod(front,at,0.):vec4(0.); float cov=f.a, shade=textureLod(shadow,uv,0.).r/small;
  // What the page gets: red shade by day, a red glow by night. Alpha takes away, colour adds.
  vec3 page=mix(PAPER,NIGHT,dark), lit=dark>.5?NIGHT+vec3(.075,.004,.003)*(1.-exp(-shade*.3)):PAPER*exp(-S*shade*.135)*(1.-.12*(1.-exp(-shade*.5)));
  vec3 base=srgb(page), want=srgb(lit); vec3 q=want/base;
  float al=clamp(1.-min(q.r,min(q.g,q.b)),0.,1.); float grain=(fract(sin(dot(gl_FragCoord.xy,vec2(12.9898,78.233)))*43758.5)-.5)/255.;
  vec4 bg=vec4(max(want-base*(1.-al)+grain*step(.0005,shade),0.),al);
  if(cov<.004){ o=bg; return; }
  vec2 dg=textureLod(depth,at,0.).rg/small; float d=dg.x;
  vec3 n=f.xyz/cov*2.-1.; float one=length(n); n/=max(one,.001); one=smoothstep(.86,.985,one)*smoothstep(.5,1.,cov);  // where faces meet in one pixel there is no single mirror
  // A flat sheet lets the title through unmoved; only where the surface curves away does it bend.
  vec2 bend=-(n.xy-tilt)*unit*.05*smoothstep(.02,.4,d);
  float w=title.z>0.?ink(px+bend):0.;
  // The title lies under the top sheet, not under all of them, so no depth of stack can swallow it.
  float dt=min(d,.04); vec3 through=exp(-S*d), c, print;
  if(dark<.5){ print=vec3(.0242,.0009,.0018)+SC*(1.-exp(-dt)); c=lit*through+SC*(1.-exp(-d*.9))+vec3(.62,.035,.02)*(1.-exp(-dg.y*.5))*exp(-S*d*.12)*.34; c*=mix(vec3(1.),vec3(.95,.5,.45),1.-exp(-dg.y*1.5*exp(-d*1.2))); }
  else { float l=1.-exp(-d*1.7); l*=l/(l+.22)*1.2;
    c=lit*through+vec3(.80,.27,.19)*l*exp(-S*d*.42)+vec3(.05,.0005,.001)*(1.-exp(-d))+vec3(.95,.13,.07)*(1.-exp(-dg.y*.5))*exp(-S*d*.12)*.42; print=vec3(.94,.79,.73)*exp(-S*dt); }
  c=mix(c,print,w);
  vec3 v=normalize(vec3((px-mid)/unit*.11,-1.));
  float fr=.036+.964*pow(1.-max(n.z,0.),5.);
  c+=studio(reflect(v,n))*min(fr,.5)*one*1.35*vec3(1.,.95,.92);
  o=mix(bg,vec4(srgb(c)+grain,1.),cov);
}`

const BOTH = [0x8CE0, 0x8D00]
export function renderer(canvas, count) {
  const gl = canvas.getContext('webgl2', { antialias: false, depth: false })
  if (!gl) return null
  const float = gl.getExtension('EXT_color_buffer_half_float') || gl.getExtension('EXT_color_buffer_float'), K = gl
  // All programs are handed over first and asked about later, so the driver can work on them at the same time.
  const jobs = [[BOX, DEPTH, 'vp eye small'], [BOX, FRONT, 'vp eye view slosh time rnd'], [QUAD, MIX, 'depth front words shadow small unit dark size mid title tilt core'], [QUAD, SHADE, 'wide small unit lod size']].map(([v, f, names]) => {
    const p = gl.createProgram()
    for (const [t, s] of [[K.VERTEX_SHADER, v], [K.FRAGMENT_SHADER, f]]) { const h = gl.createShader(t); gl.shaderSource(h, '#version 300 es\nprecision highp float;' + s); gl.compileShader(h); gl.attachShader(p, h) }
    gl.linkProgram(p); return { p, names, u: {} }
  })
  const vao = gl.createVertexArray(), empty = gl.createVertexArray(), cube = []
  gl.bindVertexArray(vao)
  for (let ax = 0; ax < 3; ax++) for (const s of [-1, 1]) {
    const c = [[-1, -1], [1, -1], [1, 1], [-1, -1], [1, 1], [-1, 1]]
    for (const [u, v] of s > 0 ? c : c.reverse()) { const q = [0, 0, 0]; q[ax] = s; q[(ax + 1) % 3] = u; q[(ax + 2) % 3] = v; cube.push(...q) }
  }
  gl.bindBuffer(K.ARRAY_BUFFER, gl.createBuffer()); gl.bufferData(K.ARRAY_BUFFER, new Float32Array(cube), K.STATIC_DRAW)
  gl.enableVertexAttribArray(0); gl.vertexAttribPointer(0, 3, K.FLOAT, false, 0, 0)
  const data = new Float32Array(count * 9), buf = gl.createBuffer()
  gl.bindBuffer(K.ARRAY_BUFFER, buf); gl.bufferData(K.ARRAY_BUFFER, data.byteLength, K.DYNAMIC_DRAW)
  for (const [i, n, at] of [[1, 4, 0], [2, 4, 16], [3, 1, 32]]) { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, n, K.FLOAT, false, 36, at); gl.vertexAttribDivisor(i, 1) }

  const tex = min => { const t = gl.createTexture(); gl.bindTexture(K.TEXTURE_2D, t); for (const [k, v] of [[K.TEXTURE_MIN_FILTER, min], [K.TEXTURE_MAG_FILTER, K.LINEAR], [K.TEXTURE_WRAP_S, K.CLAMP_TO_EDGE], [K.TEXTURE_WRAP_T, K.CLAMP_TO_EDGE]]) gl.texParameteri(K.TEXTURE_2D, k, v); return t }
  const T = [tex(K.LINEAR), tex(K.LINEAR), tex(K.LINEAR), tex(K.LINEAR), tex(K.LINEAR_MIPMAP_LINEAR)], fb = [0, 0, 0, 0, 0].map(() => gl.createFramebuffer()), rb = [0, 0].map(() => gl.createRenderbuffer())
  // Without a float target the sums are kept in 8 bits, scaled to fit.
  const small = float ? 1 : 1 / 14, F = float ? [K.RG16F, K.RG, K.HALF_FLOAT] : [K.RGBA8, K.RGBA, K.UNSIGNED_BYTE], F1 = float ? [K.R16F, K.RED, K.HALF_FLOAT] : F
  let w = 0, h = 0, m = 0, ready = false
  const store = (i, x, y, f, to) => { gl.bindTexture(K.TEXTURE_2D, T[i]); gl.texImage2D(K.TEXTURE_2D, 0, f[0], x, y, 0, f[1], f[2], null); gl.bindFramebuffer(K.FRAMEBUFFER, fb[to]); gl.framebufferTexture2D(K.FRAMEBUFFER, K.COLOR_ATTACHMENT0, K.TEXTURE_2D, T[i], 0) }
  const on = (unit, i) => { gl.activeTexture(K.TEXTURE0 + unit); gl.bindTexture(K.TEXTURE_2D, T[i]) }
  return {
    data, gl,
    // The buffers are cut to the stack (w, h); only the shadow, at a quarter of the resolution, reaches m further out.
    size(W, H, tw, th, margin) {
      if (canvas.width !== W || canvas.height !== H) { canvas.width = W; canvas.height = H }
      if (tw === w && th === h && margin === m) return
      w = tw; h = th; m = margin
      gl.activeTexture(K.TEXTURE0)
      store(0, w, h, F, 0); store(1, w, h, [K.RGBA8, K.RGBA, K.UNSIGNED_BYTE], 1); store(4, (w + 2 * m) >> 2, (h + 2 * m) >> 2, F1, 2); store(3, (w + 2 * m) >> 2, (h + 2 * m) >> 2, F1, 4)
      gl.bindFramebuffer(K.FRAMEBUFFER, fb[3])
      for (const [i, f, at] of [[0, K.RGBA8, K.COLOR_ATTACHMENT0], [1, K.DEPTH_COMPONENT16, K.DEPTH_ATTACHMENT]]) { gl.bindRenderbuffer(K.RENDERBUFFER, rb[i]); gl.renderbufferStorageMultisample(K.RENDERBUFFER, 4, f, w, h); gl.framebufferRenderbuffer(K.FRAMEBUFFER, at, K.RENDERBUFFER, rb[i]) }
    },
    words(source) { on(2, 2); gl.texImage2D(K.TEXTURE_2D, 0, K.R8, K.RED, K.UNSIGNED_BYTE, source); gl.activeTexture(K.TEXTURE0) },
    draw(s) {
      const [A, B, C, E] = jobs
      if (!ready) { for (const j of jobs) { if (!gl.getProgramParameter(j.p, K.LINK_STATUS)) throw Error(gl.getProgramInfoLog(j.p) || 'link'); for (const n of j.names.split(' ')) j.u[n] = gl.getUniformLocation(j.p, n); gl.useProgram(j.p); gl.uniform1f(j.u.small, small) }
        gl.useProgram(C.p); ['depth', 'front', 'words', 'shadow'].forEach((n, i) => gl.uniform1i(C.u[n], i)); ready = true }
      const W = canvas.width, H = canvas.height, { x, y } = s, bw = w + 2 * m, bh = h + 2 * m, q = [bw >> 2, bh >> 2]
      gl.viewport(-x, -y, W, H)
      gl.bindBuffer(K.ARRAY_BUFFER, buf); gl.bufferSubData(K.ARRAY_BUFFER, 0, data)
      gl.bindVertexArray(vao); gl.enable(K.CULL_FACE); gl.clearColor(0, 0, 0, 0)
      // 1. How much liquid.
      gl.bindFramebuffer(K.FRAMEBUFFER, fb[0]); gl.clear(K.COLOR_BUFFER_BIT)
      gl.useProgram(A.p); gl.uniformMatrix4fv(A.u.vp, false, s.vp); gl.uniform3fv(A.u.eye, s.eye)
      gl.enable(K.BLEND); gl.blendFunc(K.ONE, K.ONE); gl.drawArraysInstanced(K.TRIANGLES, 0, 36, count); gl.disable(K.BLEND)
      // 2. The front surface; four samples a pixel give the edges.
      gl.bindFramebuffer(K.FRAMEBUFFER, fb[3]); gl.enable(K.DEPTH_TEST); gl.clear(K.COLOR_BUFFER_BIT | K.DEPTH_BUFFER_BIT)
      gl.useProgram(B.p); gl.uniformMatrix4fv(B.u.vp, false, s.vp); gl.uniform3fv(B.u.eye, s.eye); gl.uniform1f(B.u.rnd, s.round); gl.uniformMatrix3fv(B.u.view, false, s.view); gl.uniform1f(B.u.slosh, s.slosh); gl.uniform1f(B.u.time, s.time)
      gl.drawArraysInstanced(K.TRIANGLES, 0, 36, count); gl.disable(K.DEPTH_TEST); gl.disable(K.CULL_FACE)
      gl.bindFramebuffer(K.READ_FRAMEBUFFER, fb[3]); gl.bindFramebuffer(K.DRAW_FRAMEBUFFER, fb[1]); gl.blitFramebuffer(0, 0, w, h, 0, 0, w, h, K.COLOR_BUFFER_BIT, K.NEAREST); gl.invalidateFramebuffer(K.READ_FRAMEBUFFER, BOTH)
      // 3. The shadow.
      gl.bindFramebuffer(K.FRAMEBUFFER, fb[2]); gl.clear(K.COLOR_BUFFER_BIT); gl.bindFramebuffer(K.READ_FRAMEBUFFER, fb[0])
      gl.blitFramebuffer(0, 0, w, h, m >> 2, m >> 2, (m + w) >> 2, (m + h) >> 2, K.COLOR_BUFFER_BIT, K.LINEAR)
      on(0, 4); gl.generateMipmap(K.TEXTURE_2D); gl.bindVertexArray(empty); gl.bindFramebuffer(K.FRAMEBUFFER, fb[4]); gl.viewport(0, 0, q[0], q[1])
      gl.useProgram(E.p); gl.uniform1f(E.u.unit, s.unit); gl.uniform2f(E.u.size, bw, bh); gl.uniform1f(E.u.lod, Math.max(0, Math.log2(s.unit * .23) - 2)); gl.drawArrays(K.TRIANGLES, 0, 3)
      // 4. Light through all of it, onto the page.
      gl.bindFramebuffer(K.FRAMEBUFFER, null); gl.viewport(x - m, y - m, bw, bh); gl.useProgram(C.p); for (let i = 0; i < 4; i++) on(i, i)
      gl.activeTexture(K.TEXTURE0)
      gl.uniform1f(C.u.dark, s.dark); gl.uniform1f(C.u.unit, s.unit); gl.uniform2f(C.u.tilt, s.view[3], s.view[4]); gl.uniform2f(C.u.size, bw, bh); gl.uniform2f(C.u.core, m, m); gl.uniform2f(C.u.mid, s.midx - x + m, s.midy - y + m)
      gl.uniform4f(C.u.title, s.tx - x + m, s.ty - y + m, s.tw, s.th)
      gl.drawArrays(K.TRIANGLES, 0, 3)
    },
  }
}
