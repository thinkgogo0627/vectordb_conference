"use strict";

function rareChart(current, past) {
  const low = Math.min(0, ...current, ...past), high = Math.max(0, ...current, ...past);
  const y = x => 9 + (high - x) * 82 / (high - low || 1);
  const points = series => [0, ...series].map((v, i) => `${i * 25},${y(v)}`).join(" ");
  return `<svg viewBox="-2 0 304 104" role="img" aria-label="${past.length ? '기준 종목과 과거 사례의 5분 간격 가격 흐름 비교' : '기준 종목의 5분 간격 가격 흐름'}" fill="none">
    <path stroke="var(--line)" d="M0 ${y(0)}H300 M75 5V95 M150 5V95 M225 5V95"/>
    ${past.length ? `<polyline class="past" points="${points(past)}"/>` : ""}
    <polyline class="current" points="${points(current)}"/>
  </svg>`;
}

function rareResult(r) {
  const top = r.top < .001 ? "상위 0.1% 안" : `상위 ${+(r.top * 100).toFixed(2)}%`;
  const label = r.top <= .01 ? "매우 드문" : r.top <= .05 ? "드문" : r.top <= .3 ? "조금 드문" : "흔한";
  const date = t => new Date(t).toLocaleDateString("ko-KR", { year: "numeric", month: "short", day: "numeric" });
  const history = r.history;
  const cases = r.cases.map((c, i) => `<article>
    <div class="head"><a ${link(c.symbol, "detail")} title="${esc(c.name || c.symbol)}">${title(c)}</a>${pct(c.ret60)}</div>
    <p class="mut num">${day(c.as_of)}까지 · 거리 ${c.distance.toFixed(3)}</p>
    ${rareChart(r.path, c.path)}
    <div class="rare-key"><span>${esc(r.symbol)}</span><span>${esc(c.symbol)}</span>
      ${(c.within ?? i < r.count) ? '<b>유사 기준 충족</b>' : ""}</div>
    </article>`).join("");
  return `<div class="rare-summary">
    <div><p class="eye">${label} 움직임</p><strong>${top}</strong>
    <p>기준에 맞는 과거 사례는 <b>${r.more ? "200번 넘게" : r.count + "번"}</b></p>
    <p class="mut">${date(history.from)} ~ ${date(history.to)}<br>
    ${r.asset_class === "crypto" ? "코인" : "미국 주식"} ${history.windows.toLocaleString()}개 구간과 비교</p></div>
    <div class="rare-trend">${rareChart(r.path, [])}
      <div class="head mut"><span>60분 전</span><span>${esc(r.symbol)} · ${hm(r.as_of)}</span></div></div>
    <details><summary>어떻게 계산했나요?</summary>
    <p>가격과 거래량 등 30개 값으로 최근 60분과 가까운 과거 구간을 찾습니다. 열 번째 이웃까지의 거리가 과거 표본보다 클수록 드문 움직임입니다.</p>
    <p>과거 표본의 열 번째 이웃 거리 중 95번째 백분위 이내를 유사 사례로 셉니다. 같은 종목에서 60분 이내에 겹치는 사례는 한 번만 셉니다.</p>
    <p>희귀도는 표본을 바탕으로 추정합니다. ${r.exact === false ? "사례가 200건을 넘어 근사 검색으로 찾은 구간을 표시합니다." : "유사 사례 수는 거리 기준으로 확인합니다."}</p></details>
    </div>
    <h2>가까운 과거 구간 ${r.cases.length}개</h2>
    <p class="mut">${r.count < r.cases.length ? "유사 기준에 못 미친 구간도 거리순으로 표시합니다. " : ""}차트는 시작 가격부터 60분간의 변화를 종목별 평소 변동폭으로 나눈 값입니다. 등락률은 실제 가격 기준입니다.</p>
    <div class="rare-grid">${cases}</div>
    <details class="rare-after"><summary>이후 60분의 등락률 보기</summary>
    <p>참고용이며 가격 예측이 아닙니다. 다음 구간이 없으면 표시하지 않습니다.</p>
    <ul>${r.cases.map(c => `<li><div class="r"><span>${esc(c.symbol)} · ${day(c.as_of)}</span>${pct(c.next_ret60) || "—"}</div></li>`).join("")}</ul></details>`;
}

async function rareDetail(route, me) {
  const [raw, query] = route.split("?");
  const symbol = decodeURIComponent(raw);
  let at = new URLSearchParams(query).get("at") || "auto", requestId = 0;
  app.innerHTML = `<p class="eye">기능 2 · 과거 사례</p><p><a href="#/rare">← 다른 종목 선택</a></p>
    <section id="rarity"><p class="mut">과거 구간을 비교하고 있습니다…</p></section>`;
  const out = $("#rarity");
  const load = async () => {
    const id = ++requestId;
    try {
      const r = await get("/api/rarity", {symbol, at});
      if (seq !== me || id !== requestId) return;
      if (r.us_live && at !== "auto") { at = "auto"; return load(); }
      const message = WHY[r.reason] || r.error;
      out.innerHTML = `<div class="head"><h1>${title(r)}</h1>${pct(r.ret60)}</div>
        ${r.asset_class === "crypto" ? seg(r) : ""}${closeNote(r)}
        ${r.as_of ? `<p class="mut">${day(r.as_of)} 기준 · 최근 60분</p>` : ""}
        ${r.error ? `<p>${esc(message)}</p><button data-retry>다시 확인</button>` : rareResult(r)}`;
    } catch (e) {
      if (seq === me && id === requestId) out.innerHTML = err(e) + "<button data-retry>다시 확인</button>";
    }
  };
  out.onclick = e => {
    const b = e.target.closest("[data-at],[data-retry]");
    if (b) { at = b.dataset.at || at; load(); }
  };
  await load();
  if (me === seq) timer = setInterval(() => {
    if (!document.hidden && !out.querySelector("details[open]")) load();
  }, 60000);
}
