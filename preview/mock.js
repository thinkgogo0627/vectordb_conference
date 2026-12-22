"use strict";
// Serialized into an isolated iframe. All API responses and user activity stay in this tab.
function installMock({state, route, live, revision}) {
  const save = () => parent.postMessage({revision, state, route: location.hash || "#/"}, "*");
  const failure = message => parent.postMessage({revision, error: message}, "*");
  addEventListener("error", e => { if (e.message) failure(e.message); });
  addEventListener("unhandledrejection", e => failure(String(e.reason)));
  // app.js already opens the initial route once on load.
  if (route !== "#/" && location.hash !== route) {
    addEventListener("hashchange", e => e.stopImmediatePropagation(), {once:true});
    location.hash = route;
  }
  addEventListener("hashchange", save);
  // srcdoc anchors would otherwise resolve against the outer preview file.
  document.addEventListener("click", e => {
    const link = e.target.closest('a[href^="#"]');
    if (link) { e.preventDefault(); location.hash = link.getAttribute("href"); }
  });
  const storage = state.storage ||= {};
  Object.defineProperty(window, "localStorage", {value: {
    getItem: key => storage[key] ?? null,
    setItem(key, value) { storage[key] = String(value); save(); },
    removeItem(key) { delete storage[key]; save(); }
  }});

  const minute = 60000, now = Math.floor(Date.now()/minute)*minute;
  const close = new Date(now);
  close.setUTCHours(21, 0, 0, 0);
  while (+close > now || [0,6].includes(close.getUTCDay())) close.setUTCDate(close.getUTCDate()-1);
  const iso = t => new Date(t).toISOString();
  const groups = new Map();
  const items = [
    ["NVDA","엔비디아",143.26,"반도체"], ["AMD","AMD",122,"반도체"], ["MU","마이크론",95,"반도체"],
    ["AAPL","애플",218,"빅테크"], ["MSFT","마이크로소프트",406,"빅테크"], ["META","메타",550,"빅테크"],
    ["GOOGL","알파벳",168,"빅테크"], ["TSLA","테슬라",318,"자동차"], ["LI","리오토",22,"자동차"],
    ["COIN","코인베이스",182,"금융"], ["MSTR","스트래티지",286,"금융"],
    ["QQQ","인베스코 나스닥 100 ETF",480,"ETF"], ["SLV","은 ETF",32,"ETF"], ["SPY","SPDR S&P 500 ETF",583,"ETF"],
    ["KRW-BTC","비트코인",134500000,"코인"], ["KRW-ETH","이더리움",4440000,"코인"],
    ["KRW-SOL","솔라나",254000,"코인"], ["KRW-XRP","리플",3140,"코인"], ["KRW-DOGE","도지코인",265,"코인"],
    ["KRW-ADA","에이다",912,"코인"], ["KRW-AVAX","아발란체",33200,"코인"], ["KRW-LINK","체인링크",22330,"코인"],
    ["KRW-SUI","수이",3900,"코인"], ["KRW-NEAR","니어프로토콜",5460,"코인"], ["KRW-TRX","트론",418,"코인"],
    ["KRW-XYZ","거래 부족 예시",110,"코인"]
  ].map(([symbol,name,price,group],i) => {
    const x = {symbol, name, price, asset_class: group === "코인" ? "crypto" : "us_equity",
      ret60: (i % 2 ? -1 : 1) * (.003 + (i*7 % 17)/400), in_universe: true};
    if (!groups.has(group)) groups.set(group, []);
    groups.get(group).push(x);
    return x;
  });
  const find = s => items.find(x => x.symbol === s);
  const us = x => x.asset_class === "us_equity";
  const sparse = x => x.symbol === "KRW-XYZ";
  const watched = state.watched ||= ["NVDA","KRW-BTC"];
  const events = state.events ||= ["SLV","TSLA","KRW-ETH"].map((symbol,i) =>
    ({symbol, name:find(symbol).name, type:"view", surface:"home", ts:now-(i+1)*minute, meta:{}}));
  const recent = () => [...new Set(events.filter(e => e.type === "view").map(e => e.symbol))];
  const basis = (at, base) => {
    const last = !live && (at === "close" || (at !== "now" && base.some(us)));
    return {at:last ? "close" : "now", us_live:live, close_at:live ? null : iso(close),
      as_of:iso(last ? close : now), usual_until:iso(now-86400000).slice(0,10), indexed_s_ago:12};
  };
  const active = (x, meta) => !sparse(x) && (!us(x) || live || meta.at === "close");
  function path(x, n) {
    const seed = items.indexOf(x) + 1;
    return Array.from({length:n}, (_,i) => {
      const t = (i+1)/n;
      return x.ret60*t + Math.sin(Math.PI*t)*(.009*Math.sin(seed+9*t)+.004*Math.cos(25*t));
    });
  }
  function results(base, meta, excluded) {
    return items.filter(x => active(x, meta) && !excluded.includes(x.symbol)).slice(0,10).map((x,i) => {
      const why = base[i % base.length];
      return {...x, as_of:meta.as_of, distance:.21+i*.026, usual_rank:i%3 ? null : i+2,
        same_underlying:x.symbol === "QQQ" ? ["TQQQ","QQQM"] : [],
        because:why?.symbol, because_name:why?.name};
    });
  }
  function rarity(x, meta) {
    const [top,count,more] = ({NVDA:[.429,200,true], SLV:[.0365,3,false], LI:[.0105,0,false],
      "KRW-BTC":[.0005,1,false]})[x.symbol] || [.138,43,false];
    const t = Date.parse(meta.as_of);
    const line = path(x,12).map(v => v*55);
    const cases = items.filter(y => !sparse(y) && us(y) === us(x) && x !== y).slice(0,10).map((y,i) =>
      ({...y, as_of:iso(t-(i+1)*2*86400000), distance:.321+i*.013, within:i<count,
        path:line.map((v,j) => v+.16*Math.sin(i+j*2)), next_ret60:i===4 ? null : -y.ret60/2}));
    return {...x, ...meta, top, count, more, cases, path:line, exact:!more,
      history:{from:iso(t-30*86400000), to:iso(t-3600000), windows:us(x) ? 1057571 : 269295}};
  }

  function respond(endpoint, q, body) {
    const x = find(q.symbol);
    const meta = basis(q.at, x ? [x] : []);
    switch (endpoint) {
      case "/api/join":
        if (!body.name) throw new Error("이름을 입력해 주세요.");
        return {user:"demo", name:body.name, token:"local-preview"};
      case "/api/home": {
        const movers = stock => items.filter(y => us(y) === stock && !sparse(y))
          .sort((a,b) => Math.abs(b.ret60)-Math.abs(a.ret60)).slice(0,5);
        return {...meta, popular:["NVDA","KRW-BTC","TSLA","SLV","LI","KRW-XYZ"].map(find),
          groups:[...groups].map(([name,items]) => ({name,items})), movers:{us:movers(true),crypto:movers(false)}};
      }
      case "/api/symbols":
        return {results:items.filter(y => (y.symbol+" "+y.name).toLowerCase().includes(q.q.toLowerCase()))};
      case "/api/events":
        if (!find(body.symbol)) throw new Error("모르는 종목입니다.");
        if (body.type === "watch_add" && !watched.includes(body.symbol)) watched.unshift(body.symbol);
        if (body.type === "watch_remove" && watched.includes(body.symbol)) watched.splice(watched.indexOf(body.symbol),1);
        events.unshift({...body, name:find(body.symbol).name, ts:Date.now()});
        events.length = Math.min(events.length, 150);
        save();
        return {event_id:"preview-"+Date.now()};
      case "/api/recommend": {
        const viewed = recent();
        const ids = q.basis === "recent" ? viewed.slice(0,3) : watched;
        const base = ids.map(find), stamp = basis(q.at, base);
        const used = base.filter(y => active(y,stamp));
        const excluded = ids.concat(q.seen === "1" ? [] : viewed);
        return {...stamp, base, applied:true, seen:viewed.filter(s => !ids.includes(s)).length,
          unavailable:base.filter(y => !used.includes(y)).map(y => ({...y, reason:sparse(y) ? "too_sparse" : "old"})),
          results:used.length ? results(used,stamp,excluded) : []};
      }
      case "/api/log": {
        const times = events.filter(e => e.type === "rec_reflected").map(e => e.meta.ms).sort((a,b) => a-b);
        return {events, reflect:{n:times.length, p50_ms:times[Math.floor(times.length/2)], p95_ms:times[Math.floor(times.length*.95)]}};
      }
      case "/api/symbol":
      case "/api/similar":
      case "/api/rarity": {
        if (!x) return {...meta,symbol:q.symbol,error:"모르는 종목",reason:"unknown_symbol"};
        const reason = sparse(x) ? "too_sparse" : active(x,meta) ? "ok" : "outside_session";
        if (endpoint === "/api/symbol") {
          const points = path(x,60).map((v,i) => [Date.parse(meta.as_of)-(59-i)*minute, x.price*(1+v)/(1+x.ret60)]);
          return {...x,...meta,watched:watched.includes(x.symbol),reason,points};
        }
        if (reason !== "ok") return {...x,...meta,reason,error:"비교할 수 없습니다"};
        if (endpoint === "/api/rarity") return rarity(x,meta);
        return {...meta,candidates:live || meta.at === "close" ? 1815 : 63,
          same_underlying:x.symbol === "NVDA" ? [{symbol:"NVDL",corr:.95},{symbol:"NVDX",corr:.88}] : [],
          results:results([],meta,[x.symbol])};
      }
      default: throw new Error("미리보기에서 지원하지 않는 요청입니다.");
    }
  }
  window.fetch = async (path, opt = {}) => {
    try {
      const url = new URL(path,"https://preview.invalid/");
      const value = respond(url.pathname, Object.fromEntries(url.searchParams), JSON.parse(opt.body || "{}"));
      await new Promise(resolve => setTimeout(resolve, 80));
      return Response.json(value);
    } catch (e) {
      return Response.json({error:e.message},{status:400});
    }
  };
}
