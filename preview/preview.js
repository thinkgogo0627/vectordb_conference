"use strict";
// Read only the HTML and local assets referenced by it. Never load the repository root.
const el = id => document.getElementById(id);
const frame = document.querySelector("iframe");
let folder, snapshot, state = {}, route = "#/", revision = 0;

function showError(message = "") {
  el("error").hidden = !message;
  el("error").textContent = message;
}

async function readFile(path) {
  const parts = path.replace(/^\.\//, "").split("/");
  if (!/\.(html|js|css)$/i.test(path) || parts.some(p => !p || p === ".." || /[:\\]/.test(p)))
    throw new Error("web 폴더의 HTML, CSS, JS 파일만 읽을 수 있습니다.");
  let current = folder;
  for (const name of parts.slice(0, -1)) current = await current.getDirectoryHandle(name);
  return (await (await current.getFileHandle(parts.at(-1))).getFile()).text();
}

async function render() {
  showError();
  try {
    const read = folder ? readFile : snapshot;
    const doc = new DOMParser().parseFromString(await read("index.html"), "text/html");
    if (!doc.querySelector("#app")) throw new Error("web 폴더 안의 index.html을 확인해 주세요.");
    for (const link of doc.querySelectorAll('link[rel="stylesheet"]')) {
      const style = doc.createElement("style");
      style.textContent = await read(link.getAttribute("href"));
      link.replaceWith(style);
    }
    for (const script of doc.querySelectorAll("script[src]")) {
      const src = script.getAttribute("src");
      script.textContent = (await read(src)).replace(/<\/script/gi, "<\\/script") + "\n//# sourceURL=" + src + "\n";
      script.removeAttribute("src");
    }
    const boot = doc.createElement("script");
    const options = JSON.stringify({state, route, live: el("market").value === "live", revision: ++revision});
    boot.textContent = `(${installMock.toString()})(${options.replaceAll("<", "\\u003c")});`;
    doc.head.prepend(boot);
    frame.srcdoc = "<!doctype html>" + doc.documentElement.outerHTML;
    frame.hidden = false;
    el("welcome").hidden = true;
  } catch (e) {
    showError("미리보기를 열 수 없습니다. web 폴더와 파일 이름을 확인해 주세요. " + e.message);
  }
}

async function choose() {
  if (!window.showDirectoryPicker) return el("files").click();
  try {
    folder = await window.showDirectoryPicker({mode:"read"});
    await render();
  } catch (e) {
    if (e.name !== "AbortError") el("files").click();
  }
}

el("files").onchange = () => {
  folder = null;
  const files = new Map([...el("files").files].map(f => [f.webkitRelativePath.split("/").slice(1).join("/"), f]));
  const cache = new Map();
  snapshot = path => {
    const file = files.get(path.replace(/^\.\//, ""));
    if (!file) throw new Error(path);
    if (!cache.has(path)) cache.set(path, file.text());
    return cache.get(path);
  };
  render();
  el("files").value = "";
};
el("pick").onclick = choose;
el("refresh").onclick = () => folder ? render() : choose();
el("market").onchange = () => {
  // The detail link pins the old session. Re-evaluate it for the new market.
  if (route.startsWith("#/rare/")) route = route.split("?")[0];
  if (!frame.hidden) render();
};
el("phone").onclick = () => el("phone").setAttribute("aria-pressed", frame.classList.toggle("phone"));
el("reset").onclick = () => {
  if (frame.hidden) return;
  state = {};
  route = "#/";
  render();
};
window.addEventListener("message", e => {
  if (e.source !== frame.contentWindow || e.data?.revision !== revision) return;
  if (e.data.error) return showError(e.data.error);
  state = e.data.state;
  route = e.data.route;
});
