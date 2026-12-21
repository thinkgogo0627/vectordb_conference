"use strict";
// 기능 1: 종목을 골라(첫 화면) 유사하게 움직이는 종목을 본다(종목 화면)
// ---------- 첫 화면: 눌러서 고르기 + 검색 ----------
function search(me, rare = false) {
  const target = (s, origin) => rare ? `href="#/rare/${encodeURIComponent(s)}"` : link(s, origin);
  const queryKey = rare ? "rareQ" : "q";
  app.innerHTML = `<p class="eye">기능 ${rare ? 2 : 1}</p><h1>${rare ? "이 움직임, 얼마나 드물까요?" : "어떤 종목이 궁금하세요?"}</h1><label><span class="mut">종목을 누르거나 이름으로 찾아보세요</span>
    <input id="q" type="search" autocomplete="off" placeholder="엔비디아, 비트코인, NVDA" value="${esc(store.get(queryKey, ""))}"></label><div id="out" style="margin-top:14px"></div>`;
  const q = $("#q"), out = $("#out");
  let t = null, n = 0, home = null, group = store.get("group", "");
  const pills = xs => `<div class="chips">${xs.map(x => `<a ${target(x.symbol, "home")}>${esc(x.name || x.symbol)}</a>`).join("")}</div>`;
  const list = xs => `<ul>${xs.map(x => `<li><a ${target(x.symbol, "home")}>${title(x)}${pct(x.ret60)}</a></li>`).join("")}</ul>`;
  const draw = () => {
    if (!home) { out.innerHTML = `<p class="mut">불러오는 중…</p>`; return; }
    const g = home.groups.find(x => x.name === group) || home.groups[0], us = home.movers.us, co = home.movers.crypto;
    out.innerHTML = `<h2>대표 종목</h2>${pills(home.popular)}
      <div class="cols2">${us.length ? `<section><h2>크게 움직인 미국 주식 <span class="mut">${home.us_live ? "최근 60분" : "마지막 미국 장의 끝 60분"}</span></h2>${list(us)}</section>` : ""}
      ${co.length ? `<section><h2>크게 움직인 코인 <span class="mut">최근 60분</span></h2>${list(co)}</section>` : ""}</div>
      ${g ? `<h2>분야별로 고르기</h2><div class="chips" role="group" aria-label="분야">${home.groups.map(x => `<button data-g="${esc(x.name)}" class="${x === g ? "on" : ""}" aria-pressed="${x === g}">${esc(x.name)}</button>`).join("")}</div>
      <div class="pick">${pills(g.items)}</div>` : ""}`;
  };
  const load = async () => {
    try { home = await get("/api/home"); } catch (e) { if (me === seq && !q.value.trim() && !home) out.innerHTML = err(e); return; }
    if (me === seq && !q.value.trim()) draw();
  };
  out.onclick = e => { const b = e.target.closest("[data-g]"); if (b) { group = b.dataset.g; store.set("group", group); draw(); $(`[data-g="${CSS.escape(group)}"]`, out).focus({ preventScroll: true }); } };
  const run = async () => {
    const v = q.value.trim(), mine = ++n;
    store.set(queryKey, v);
    if (!v) return draw();
    try {
      const r = await get("/api/symbols", { q: v });
      if (mine !== n) return;
      out.innerHTML = r.results.length
        ? `<ul>${r.results.map(x => `<li><a ${target(x.symbol, "search")}>${title(x)}<span class="mut">${x.in_universe ? (x.asset_class === "crypto" ? "코인" : "미국 주식") : "비교 대상 아님"}</span></a></li>`).join("")}</ul>`
        : `<p>맞는 종목이 없습니다.</p><p class="mut">코인과 미국 주식만 찾을 수 있습니다. 한국 주식은 없습니다. 덜 알려진 미국 주식은 영어 이름이나 종목 코드로 찾아 주세요.</p>`;
    } catch (e) { if (mine === n) out.innerHTML = err(e); }
  };
  q.oninput = () => { clearTimeout(t); t = setTimeout(run, 200); };
  run();
  load();
  timer = setInterval(() => { if (!document.hidden) load(); }, 30000);
}

// ---------- 종목 화면 (기능 1) ----------
async function detail(sym, me) {
  const surface = from;
  from = "detail";                                    // 새로고침·뒤로 가기로 다시 열면 "종목 화면"으로 남는다
  app.innerHTML = `<p class="mut">불러오는 중…</p>`;
  let first = true, at = "auto";
  const load = async () => {
    let s;
    try { s = await get("/api/symbol", { symbol: sym, user: cfg().user, at }); } catch (e) {
      if (me === seq) (first ? app : $("#note")).innerHTML = err(e);
      return;
    }
    if (me !== seq) return;
    if (s.us_live && at !== "auto") { at = "auto"; return load(); }      // 보는 동안 장이 열렸다
    if (s.error) { app.innerHTML = `<p class="err">${esc(s.error)}: ${esc(sym)}</p>`; return; }
    if (first) {
      first = false;
      app.innerHTML = `<div class="cols"><section class="card"><p class="eye">기능 1 · 기준 종목</p><div class="head"><div><h1>${esc(s.name || sym)}</h1><span class="mut">${esc(sym)}</span></div><button id="w"></button></div>
        <p class="price num" id="pr"></p><p class="mut num" id="asof" style="margin-top:0"></p><div id="ch"></div><div id="note" aria-live="polite"></div><p><a id="rare-link">얼마나 드문가 보기 →</a></p></section>
        <section><h2 id="h"></h2><div id="seg"></div><div id="sim"><p class="mut">찾는 중…</p></div></section></div>`;
      star(s.watched);
      $("#w").onclick = () => toggle(sym, me);
      $("#seg").onclick = e => { const b = e.target.closest("[data-at]"); if (b) { at = b.dataset.at; load(); } };
      send("view", sym, surface, { at: s.at }).catch(e => { if (me === seq) $("#note").innerHTML = err(new Error("조회 기록을 남기지 못했습니다. " + e.message)); });
    }
    $("#pr").innerHTML = `${price(s.price, s.asset_class)} ${pct(s.ret60)}`;
    $("#rare-link").href = "#/rare/" + encodeURIComponent(sym) + "?at=" + s.at;
    const last = s.at === "close";
    $("#asof").textContent = !s.as_of ? "최근 시세가 없습니다." : last ? `마지막 미국 장 ${day(s.as_of)} 시세, 그 전 60분 등락` : `${hm(s.as_of)} 시세 기준, 최근 60분 등락`;
    $("#h").textContent = last ? "마지막 미국 장에서 유사하게 움직인 종목" : "지금 유사하게 움직이는 종목";
    $("#seg").innerHTML = (s.asset_class === "crypto" ? seg(s) : "") + closeNote(s);
    if (s.points.length > 1) chart($("#ch"), s.points, s.asset_class);
    const no = reason => `<p class="mut">지금은 비교할 수 없습니다. ${esc(WHY[reason] || reason)}.</p>`;
    if (s.reason !== "ok") { $("#sim").innerHTML = no(s.reason); return; }
    try {
      const r = await get("/api/similar", { symbol: sym, k: 10, at: s.at });
      if (me !== seq) return;
      $("#sim").innerHTML = r.error ? no(r.reason)
        : `<p class="mut num">${last ? "" : `${hm(r.as_of)} 시세 · ${Math.round(r.indexed_s_ago)}초 전 업데이트 · `}${r.candidates.toLocaleString()}종목과 비교. 거리가 작을수록 유사합니다.</p>
          ${r.same_underlying.length ? `<p class="mut">같은 기초자산이라 뺌: ${r.same_underlying.map(x => esc(x.symbol)).join(", ")}</p>` : ""}
          ${legend(r)}<ul>${r.results.map(x => row(x, "similar", r.at)).join("")}</ul>`;
    } catch (e) { if (me === seq) $("#sim").innerHTML = err(e); }
  };
  await load();
  if (me === seq) timer = setInterval(() => { if (!document.hidden) load(); }, 20000);
}

function star(on) {
  const b = $("#w");
  b.className = on ? "on" : "";
  b.textContent = on ? "★ 관심" : "☆ 관심";
  b.setAttribute("aria-pressed", on);
}

async function toggle(sym, me) {
  const b = $("#w"), add = !b.classList.contains("on"), t0 = performance.now();
  b.disabled = true;
  try {
    const { event_id } = await send(add ? "watch_add" : "watch_remove", sym, "detail");
    if (me === seq) star(add);
    for (;;) {                                        // 추천 결과에 이 변경이 들어갈 때까지 걸린 시간을 잰다
      const r = await get("/api/recommend", { user: cfg().user, after: event_id });
      const ms = Math.round(performance.now() - t0);
      if (r.applied) {
        if (me === seq) $("#note").innerHTML = `<p class="mut num">${add ? "관심 종목에 넣었습니다" : "관심 종목에서 뺐습니다"}. 추천 목록이 ${(ms / 1000).toFixed(2)}초 만에 바뀌었습니다.</p>`;
        send("rec_reflected", sym, "detail", { ms, ref: event_id }).catch(() => {});
        break;
      }
      if (ms > 10000) throw new Error("관심 종목은 저장했지만 추천 목록이 아직 바뀌지 않았습니다. 잠시 뒤 추천 탭에서 다시 확인해 주세요.");
      await new Promise(f => setTimeout(f, 50));
    }
  } catch (e) { if (me === seq) $("#note").innerHTML = err(e); } finally { b.disabled = false; }
}
