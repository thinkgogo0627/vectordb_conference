"use strict";
// ---------- 기록 ----------
async function log(me) {
  const c = cfg();
  app.innerHTML = `<p class="eye">기록</p><h1>내 활동</h1><p class="who"><span>사용자 <b>${esc(store.get("name", c.user))}</b></span><button id="bye">나가기</button></p><div id="out"><p class="mut">불러오는 중…</p></div>
    <details><summary>관리자 설정</summary><form id="f">
    <p><label><span class="mut">사용자 이름 (영문·숫자)</span><input name="user" value="${esc(c.user)}" pattern="[A-Za-z0-9_\\-]{1,32}" required></label></p>
    <p><label><span class="mut">서버 주소 (비우면 이 화면과 같은 주소)</span><input name="api" type="url" value="${esc(c.api)}"></label></p>
    <p><label><span class="mut">접근 토큰</span><input name="token" type="password" autocomplete="off" value="${esc(c.token)}"></label></p><button>저장</button></form></details>`;
  $("#f").onsubmit = e => { e.preventDefault(); store.del("name"); for (const [k, v] of new FormData(e.target)) store.set(k, v.trim()); route(); };
  $("#bye").onclick = () => { if (!confirm("나가면 이 기기에서 지금 기록과 관심 종목을 다시 볼 수 없습니다. 나갈까요?")) return; ["token", "user", "name"].forEach(store.del); location.hash = "#/"; route(); };
  try {
    const r = await get("/api/log", { user: c.user });
    if (me !== seq) return;
    const s = ms => (ms / 1000).toFixed(2) + "초";
    $("#out").innerHTML = (r.reflect.n ? `<p class="num">관심 종목을 바꾸면 추천 목록이 바뀌기까지: 보통 ${s(r.reflect.p50_ms)}, 느릴 때 ${s(r.reflect.p95_ms)} (${r.reflect.n}번 잰 값)</p>` : "")
      + (r.events.length ? `<ul>${r.events.map(x => `<li><div class="r"><b>${esc(x.name || x.symbol)} <span class="nm">${esc(TYPE[x.type] || x.type)}${x.type === "view" ? " · " + esc(FROM[x.surface] || x.surface) + "에서" : ""}${x.type === "rec_reflected" && x.meta.ms ? " · " + s(x.meta.ms) : ""}</span></b><span class="mut num">${new Date(x.ts).toLocaleString("ko-KR", { month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false })}</span></div></li>`).join("")}</ul>`
        : `<p class="mut">아직 기록이 없습니다. 종목을 열면 여기에 쌓입니다.</p>`);
  } catch (e) { if (me === seq) $("#out").innerHTML = err(e); }
}
