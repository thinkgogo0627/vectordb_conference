"use strict";
// ---------- 추천 (기능 3) ----------
// 3-1 관심 종목 기반: ☆관심 종목과 지금 유사한 종목
// 3-2 최근 찾아본 종목 기반: 최근에 연 종목 3개와 지금 유사한 종목 (서버 RECENT_N)
const REC = {
  watch: { eye: "기능 3-1", title: "관심 종목 기반 추천", base: n => `내 관심 종목 ${n}개`,
    empty: `<p>아직 관심 종목이 없습니다. 종목 화면에서 <b>☆ 관심</b>을 누르면 여기에 추천이 나옵니다.</p><p><a href="#/">종목 찾기</a></p>` },
  recent: { eye: "기능 3-2", title: "최근 찾아본 종목 기반 추천", base: n => `최근 찾아본 종목 ${n}개`,
    empty: `<p>아직 찾아본 종목이 없습니다. 종목을 열어 보면 최근에 본 3개를 기준으로 여기에 추천이 나옵니다.</p><p><a href="#/">종목 찾기</a></p>` },
};

function recBlock(r, kind) {
  const t = REC[kind];
  const head = `<p class="eye">${t.eye}</p><h2>${t.title}</h2>`;
  if (!r.base.length) return `<div class="blk">${head}${t.empty}</div>`;
  const no = Object.fromEntries(r.unavailable.map(x => [x.symbol, WHY[x.reason] || x.reason]));
  return `<div class="blk cols"><section class="card">${head}<p class="mut">${t.base(r.base.length)}</p><div class="chips">${r.base.map(x => `<a class="${no[x.symbol] ? "off" : ""}" ${link(x.symbol, kind === "watch" ? "watchlist" : "recommend")}>${esc(x.name || x.symbol)}</a>`).join("")}</div>
    ${r.unavailable.map(x => `<p class="mut">${esc(x.symbol)}: 추천에 쓰지 못했습니다. ${esc(no[x.symbol])}.</p>`).join("")}</section>
    <section><h2>${r.at === "close" ? "마지막 미국 장에서 같이 움직인 다른 종목" : "지금 같이 움직이는 다른 종목"}</h2>${seg(r)}${closeNote(r)}
    ${r.results.length ? `${legend(r)}<ul>${r.results.map(x => row(x, "recommend", r.at)).join("")}</ul>` : `<p class="mut">추천할 종목이 없습니다.</p>`}</section></div>`;
}

async function rec(me) {
  app.innerHTML = `<p class="eye">기능 3</p><h1>추천</h1><div id="opt"></div><div id="out"><p class="mut">불러오는 중…</p></div>`;
  let at = "auto";
  const load = async () => {
    const seen = store.get("seen", "0");
    try {
      const q = basis => get("/api/recommend", { user: cfg().user, k: 10, seen, at, basis });
      const [w, r] = await Promise.all([q("watch"), q("recent")]);
      if (me !== seq) return;
      if ((w.us_live || r.us_live) && at !== "auto") { at = "auto"; return load(); }
      const n = Math.max(w.seen, r.seen);
      $("#opt").innerHTML = `<label class="row2"><input id="seen" type="checkbox" ${seen === "1" ? "checked" : ""}><span>이미 본 종목도 추천에 보기${seen === "0" && n ? ` <span class="mut">(24시간 안에 본 ${n}개 뺌)</span>` : ""}</span></label>`;
      $("#out").innerHTML = recBlock(w, "watch") + recBlock(r, "recent");
      document.querySelectorAll("#out [data-at]").forEach(b => b.onclick = () => { at = b.dataset.at; load(); });
      $("#seen").onchange = e => { store.set("seen", e.target.checked ? "1" : "0"); load(); };
    } catch (e) { if (me === seq) $("#out").innerHTML = err(e); }
  };
  await load();
  if (me === seq) timer = setInterval(() => { if (!document.hidden) load(); }, 20000);
}
