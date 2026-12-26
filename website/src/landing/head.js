try{const t=localStorage.getItem("starlight-theme");if(t)document.documentElement.dataset.theme=t}catch{}
if(window.WebGL2RenderingContext&&!matchMedia("(prefers-reduced-motion: reduce)").matches&&(innerHeight>=270)&&!/[?&]still/.test(location.search))document.documentElement.classList.add("live")
