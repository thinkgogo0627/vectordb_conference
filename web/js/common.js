"use strict";
// 모든 화면이 같이 쓰는 것: 저장, API 호출, 글자 모양, 목록 한 줄, 차트. 고치면 모든 기능에 영향이 있다
const $ = (s, el = document) => el.querySelector(s);
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const store = {
  mem: {},                                            // 브라우저가 저장을 막으면 화면을 닫을 때까지만 기억한다
  get: (k, d) => { try { return localStorage.getItem(k) ?? store.mem[k] ?? d; } catch { return store.mem[k] ?? d; } },
  set: (k, v) => { store.mem[k] = v; try { localStorage.setItem(k, v); } catch { /* 사생활 보호 모드 */ } },
  del: k => { delete store.mem[k]; try { localStorage.removeItem(k); } catch { /* 사생활 보호 모드 */ } },
};
const cfg = () => ({ api: store.get("api", "").replace(/\/+$/, ""), token: store.get("token", ""), user: store.get("user", "me") });
const WHY = {
  outside_session: "미국 정규장 밖이거나 개장 후 60분이 지나지 않음", old: "장이 끝나 지금 시세가 아님", too_sparse: "최근 60분 거래가 적음",
  not_in_universe: "평소 거래가 적거나 상장한 지 얼마 안 돼 비교 대상에서 빠짐", no_bars: "최근 시세 없음", no_data: "최근 시세 없음", unknown_symbol: "모르는 종목",
};
const TYPE = { view: "조회", watch_add: "관심 추가", watch_remove: "관심 해제", rec_reflected: "추천이 바뀜" };
const FROM = { home: "첫 화면", search: "검색", similar: "유사한 종목", recommend: "추천", watchlist: "관심 종목", detail: "종목 화면" };
const app = $("#app");
let from = "detail", timer = null, seq = 0;          // seq: 화면이 바뀐 뒤 늦게 온 응답을 버리기 위한 번호

async function call(path, opt = {}) {
  const c = cfg();
  const headers = { ...(c.token ? { Authorization: "Bearer " + c.token } : {}), ...(opt.body ? { "Content-Type": "application/json" } : {}) };
  let r;
  try { r = await fetch(c.api + path, { ...opt, headers }); } catch { throw new Error("서버에 연결하지 못했습니다."); }
  const b = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(r.status === 401 ? "접속 정보가 맞지 않습니다. 기록 탭에서 나가기를 누르고 다시 시작해 주세요." : (b.error || "서버 오류"));
  return b;
}
const get = (path, q = {}) => call(path + "?" + new URLSearchParams(q));
const send = (type, symbol, surface, meta = {}) =>
  call("/api/events", { method: "POST", body: JSON.stringify({ user: cfg().user, type, symbol, surface, meta }) });

const pct = x => x == null ? "" : `<span class="num ${x > 0 ? "up" : x < 0 ? "down" : ""}">${x > 0 ? "+" : ""}${(x * 100).toFixed(2)}%</span>`;
const price = (x, ac) => x == null ? "-"
  : ac === "crypto" ? x.toLocaleString("ko-KR", { maximumFractionDigits: x < 1 ? 6 : x < 100 ? 2 : 0 }) + "원"
  : "$" + x.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const hm = t => new Date(t).toLocaleTimeString("ko-KR", { hour: "2-digit", minute: "2-digit", hour12: false });
const err = e => `<p class="err" role="alert">${esc(e.message)}</p>`;
const link = (s, f) => `href="#/s/${encodeURIComponent(s)}" data-from="${f}"`;
// 이름을 크게, 코드를 작게. 이름을 모르면 코드만
const title = x => `<b>${esc(x.name || x.symbol)}${x.name ? ` <span class="nm">${esc(x.symbol)}</span>` : ""}</b>`;
// 와/과: 마지막 한글의 받침으로 고른다 ("알파벳(구글)" → 구글과). 한글로 끝나지 않으면 와
const wa = s => { const c = s.replace(/\)+$/, "").slice(-1).charCodeAt(0) - 0xAC00; return c >= 0 && c < 11172 && c % 28 ? "과" : "와"; };
// 미국 장이 닫혀 있을 때만: 지금(코인만) ↔ 마지막 미국 장
const day = t => new Date(t).toLocaleString("ko-KR", { month: "long", day: "numeric", weekday: "short", hour: "2-digit", minute: "2-digit", hour12: false });
const seg = r => r.us_live || !r.close_at ? "" : `<div class="seg" role="group" aria-label="비교 시점">${[["now", "지금 (코인만)"], ["close", "마지막 미국 장"]].map(([v, t]) =>
  `<button data-at="${v}" class="${r.at === v ? "on" : ""}" aria-pressed="${r.at === v}">${t}</button>`).join("")}</div>`;
const closeNote = r => r.at === "close" ? `<p class="mut num">지금 시세가 아닙니다. 미국 장이 닫혀 있어 마지막 장의 끝 60분(${day(r.close_at)}까지)으로 비교했습니다.</p>` : "";
// 평소 짝 표시: 최근 거래일들의 상관 순위(market.pairs). usual_rank가 없으면(계산 못 한 종목) 표시하지 않는다
const TAG = { usual: `<span class="tag">평소에도 유사</span>`, once: `<span class="tag new">이번 1시간만 유사</span>` };
const tag = x => !("usual_rank" in x) ? "" : x.usual_rank ? TAG.usual.replace("</span>", ` · ${x.usual_rank}위</span>`) : TAG.once;
const legend = r => {
  const t = r.results.filter(x => "usual_rank" in x), n = t.filter(x => !x.usual_rank).length;
  if (!t.length) return "";
  const until = `${Number(r.usual_until.slice(5, 7))}월 ${Number(r.usual_until.slice(8))}일`;
  return `<dl class="key mut num">${n < t.length ? `<dt>${TAG.usual} <b>${t.length - n}개</b></dt><dd>최근 한 달(${until}까지)에도 유사했던 종목. 순위는 한 달 기준.</dd>` : ""}
    ${n ? `<dt>${TAG.once} <b>${n}개</b></dt><dd>평소엔 덜 유사한데 이번 1시간은 유사. 우연일 수 있음.</dd>` : ""}</dl>`;
};
const row = (x, f, at) => `<li><a ${link(x.symbol, f)}>${title(x)}${pct(x.ret60)}
  <span class="mut why num">${tag(x)}${x.because ? `<b>${esc(x.because_name || x.because)}</b>${wa(x.because_name || x.because)} 유사 · ` : ""}거리 ${x.distance.toFixed(2)}${at === "close" ? "" : ` · ${hm(x.as_of)} 시세`}${x.same_underlying?.length ? " · 같은 기초자산 " + esc(x.same_underlying.join(", ")) : ""}</span></a></li>`;

function chart(el, pts, ac) {
  const W = 360, H = 150, P = 8, B = 14, xs = pts.map(p => p[0]), ys = pts.map(p => p[1]);
  const x0 = Math.min(...xs), x1 = Math.max(...xs), y0 = Math.min(...ys), y1 = Math.max(...ys);
  const X = v => P + (v - x0) / (x1 - x0 || 1) * (W - 2 * P), Y = v => y1 === y0 ? H / 2 : P + (y1 - v) / (y1 - y0) * (H - P - B - 6);
  el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="최근 60분 가격, 최저 ${price(y0, ac)}, 최고 ${price(y1, ac)}">
    <defs><linearGradient id="chart-fill" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="var(--acc)" stop-opacity=".22"/><stop offset="1" stop-color="var(--acc)" stop-opacity="0"/></linearGradient></defs>
    <line x1="0" x2="${W}" y1="${H - B + 6}" y2="${H - B + 6}" stroke="var(--line)" vector-effect="non-scaling-stroke"/>
    <polygon fill="url(#chart-fill)" points="${X(x0).toFixed(1)},${H - B + 6} ${pts.map(p => X(p[0]).toFixed(1) + "," + Y(p[1]).toFixed(1)).join(" ")} ${X(x1).toFixed(1)},${H - B + 6}"/>
    <polyline fill="none" stroke="var(--acc)" stroke-width="2" stroke-linejoin="round" vector-effect="non-scaling-stroke"
      points="${pts.map(p => X(p[0]).toFixed(1) + "," + Y(p[1]).toFixed(1)).join(" ")}"/>
    <line class="cur" y1="0" y2="${H - B + 6}" stroke="var(--mut)" vector-effect="non-scaling-stroke" visibility="hidden"/></svg>
    <p class="mut num" style="margin:0"></p>`;
  const base = `${hm(x0)}~${hm(x1)} · 최저 ${price(y0, ac)} · 최고 ${price(y1, ac)}`;
  const tip = $("p", el), cur = $(".cur", el), svg = $("svg", el);
  tip.textContent = base;
  svg.onpointermove = e => {
    const b = svg.getBoundingClientRect(), t = (e.clientX - b.left) / b.width * W;
    const p = pts.reduce((a, q) => Math.abs(X(q[0]) - t) < Math.abs(X(a[0]) - t) ? q : a);
    cur.setAttribute("x1", X(p[0])); cur.setAttribute("x2", X(p[0])); cur.setAttribute("visibility", "visible");
    tip.textContent = `${hm(p[0])} · ${price(p[1], ac)}`;
  };
  svg.onpointerleave = () => { cur.setAttribute("visibility", "hidden"); tip.textContent = base; };
}
