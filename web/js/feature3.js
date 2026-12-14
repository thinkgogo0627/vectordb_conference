"use strict";
// ---------- 추천 (기능 3) ----------
async function rec(me) {
  app.innerHTML = `<p class="eye">기능 3</p><h1>관심 종목 추천</h1><div id="out"><p class="mut">불러오는 중…</p></div>`;
  let at = "auto";
  const load = async () => {
    const seen = store.get("seen", "0");
    try {
      const r = await get("/api/recommend", { user: cfg().user, k: 10, seen, at });
      if (me !== seq) return;
      if (r.us_live && at !== "auto") { at = "auto"; return load(); }
      if (!r.watch.length) {
        $("#out").innerHTML = `<p>아직 관심 종목이 없습니다. 종목 화면에서 <b>☆ 관심</b>을 누르면 여기에 추천이 나옵니다.</p><p><a href="#/">종목 찾기</a></p>`;
        return;
      }
      const no = Object.fromEntries(r.unavailable.map(x => [x.symbol, WHY[x.reason] || x.reason]));
      $("#out").innerHTML = `<div class="cols"><section class="card"><h2>내 관심 종목 ${r.watch.length}개</h2><div class="chips">${r.watch.map(x => `<a class="${no[x.symbol] ? "off" : ""}" ${link(x.symbol, "watchlist")}>${esc(x.name || x.symbol)}</a>`).join("")}</div>
        ${r.unavailable.map(x => `<p class="mut">${esc(x.symbol)}: 추천에 쓰지 못했습니다. ${esc(no[x.symbol])}.</p>`).join("")}
        <label class="row2"><input id="seen" type="checkbox" ${seen === "1" ? "checked" : ""}><span>이미 본 종목도 보기${seen === "0" && r.seen ? ` <span class="mut">(24시간 안에 본 ${r.seen}개 뺌)</span>` : ""}</span></label></section>
        <section><h2>${r.at === "close" ? "마지막 미국 장에서 같이 움직인 다른 종목" : "지금 같이 움직이는 다른 종목"}</h2>${seg(r)}${closeNote(r)}
        ${r.results.length ? `${legend(r)}<ul>${r.results.map(x => row(x, "recommend", r.at)).join("")}</ul>` : `<p class="mut">추천할 종목이 없습니다.</p>`}</section></div>`;
      document.querySelectorAll("#out [data-at]").forEach(b => b.onclick = () => { at = b.dataset.at; load(); });
      $("#seen").onchange = e => { store.set("seen", e.target.checked ? "1" : "0"); load(); };
    } catch (e) { if (me === seq) $("#out").innerHTML = err(e); }
  };
  await load();
  if (me === seq) timer = setInterval(() => { if (!document.hidden) load(); }, 20000);
}
