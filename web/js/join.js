"use strict";
// ---------- 첫 화면: 사용자 이름 ----------
function join() {
  app.innerHTML = `<div class="join"><h1>지금 유사하게 움직이는 종목</h1>
    <p>최근 1시간 동안 유사하게 움직인 코인과 미국 주식을 찾아 줍니다.</p>
    <form id="f"><label>사용자 이름<input name="name" maxlength="20" required autocomplete="off" placeholder="별명을 적어 주세요"></label><button class="on">시작</button></form>
    <div id="note" aria-live="polite"></div>
    <p class="mut">시작하면 이름, 열어 본 종목, 관심 추가·해제와 그 시각이 저장되고 학회 발표에 쓰입니다. 실명 대신 별명을 적어 주세요. 지우고 싶으면 주소를 보낸 사람에게 말해 주세요.</p>
    <p class="mut">투자 조언이 아닙니다.</p></div>`;
  $("#f").onsubmit = async e => {
    e.preventDefault();
    const b = $("#f button");
    b.disabled = true;
    try {
      const r = await call("/api/join", { method: "POST", body: JSON.stringify({ name: new FormData(e.target).get("name").trim() }) });
      for (const k of ["token", "user", "name"]) store.set(k, r[k]);
      route();
    } catch (x) { $("#note").innerHTML = err(x); b.disabled = false; }
  };
}
