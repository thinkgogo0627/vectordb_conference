"use strict";
// 주소(#/...)에 맞는 화면을 연다.
// 새 기능을 더할 때: js/feature2.js를 만들고, 아래 ROUTES에 한 줄, index.html의 nav와 script에 한 줄씩 넣는다.
// [주소 앞부분, 켜 둘 메뉴, 화면 함수]. 위에서부터 처음 맞는 것을 쓴다. me는 화면 번호(common.js의 seq)
const ROUTES = [
  ["#/rare", "#/rare", (h, me) => h.startsWith("#/rare/") ? rareDetail(h.slice(7), me) : search(me, true)],
  ["#/s/", "#/", (h, me) => detail(decodeURIComponent(h.slice(4)), me)],
  ["#/rec", "#/rec", (h, me) => rec(me)],
  ["#/log", "#/log", (h, me) => log(me)],
  ["", "#/", (h, me) => search(me)],
];

function route() {
  clearInterval(timer);
  const me = ++seq, h = location.hash || "#/";
  const [, tab, open] = ROUTES.find(r => h.startsWith(r[0]));
  document.querySelectorAll("nav a").forEach(a => a.getAttribute("href") === tab ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current"));
  scrollTo(0, 0);
  const out = !store.get("token", "");
  $("nav").hidden = out; document.body.classList.toggle("out", out);
  if (out) return join();                             // 시작을 누르면 원래 열려던 화면으로 간다
  open(h, me);
}
document.addEventListener("click", e => { const a = e.target.closest("a[data-from]"); if (a) from = a.dataset.from; });
addEventListener("hashchange", route);
route();
