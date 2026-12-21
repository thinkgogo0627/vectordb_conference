"""⑧ 앱 API: 기능 1(지금 비슷한 종목), 기능 3(3-1 관심 종목 추천, 3-2 최근 찾아본 종목 추천), 사용자 이벤트 받기. 화면(web/)도 같이 준다.

    python -m market.api                       # http://localhost:8790  (이 PC에서만)
    python -m market.api --host 0.0.0.0        # 같은 와이파이의 폰에서. MARKET_API_TOKEN이 있어야 켜진다

- 검색·추천 계산은 vector_worker(8780)가 한다. 여기서는 관심 종목을 DB에서 읽어 넘기고 이름을 붙인다.
- at: auto(기본. 미국 장이 닫혀 있고 미국 주식이 끼어 있으면 마지막 미국 장 기준) | now | close
- 이벤트는 Kafka user.events에 넣기만 한다. DB 반영은 session_worker가 한다.
- 접근 제한: MARKET_API_TOKEN(환경변수 또는 .env)이 있으면 /api/*는 Authorization: Bearer <토큰>이 맞아야 한다.
  토큰이 없으면 이 PC에서 직접 온 요청만 받는다. 터널·프록시를 거친 요청은 거절한다.
- 사용자: 첫 화면에서 이름을 적으면 POST /api/join이 사용자 ID(u_...)를 만들고 서명한 토큰을 준다. 로그인은 없고, 주소를 아는 사람은 누구나 들어온다.
  그 토큰으로 부르면 사용자는 토큰의 ID로 고정된다(남의 기록을 읽거나 쓸 수 없다). MARKET_API_TOKEN을 바꾸면 발급한 토큰이 모두 무효가 된다.
- 요청 수 제한: 사용자마다 1분에 USER_PER_MIN번, 새 사용자는 IP마다 1분에 JOIN_PER_MIN명. IP는 메모리에서 세기만 하고 저장하지 않는다.
- 다른 주소의 화면(Vercel)에서 부르려면 MARKET_API_ORIGINS에 그 주소를 적는다 (쉼표로 구분).
"""
from __future__ import annotations

import argparse
import hmac
import json
import os
import re
import secrets
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg

from . import config as C
from .session_worker import TYPES, ensure_topic
from .store import DSN, Store

WORKER = os.environ.get("MARKET_WORKER_URL", "http://127.0.0.1:8780")
RARITY = os.environ.get("MARKET_RARITY_URL", "http://127.0.0.1:8781")
WEB = C.ROOT / "web"
FEATURED = C.ROOT / "market" / "featured.json"           # 첫 화면의 분야, 미국 주식 한글 이름
SEEN_MS = 24 * 3600 * 1000                 # 이 시간 안에 본 종목은 "이미 본 종목"
RECENT_N = 3                               # 기능 3-2: 최근에 연 종목 몇 개를 추천의 기준으로 쓰나
SURFACES = {"home", "search", "similar", "recommend", "watchlist", "detail"}
ORIGINS = {"human", "sim"}
USER_RE = re.compile(r"[A-Za-z0-9_-]{1,32}")
NAME_MAX = 20
MAX_BODY = 4096
USER_PER_MIN = 600                         # 관심을 누르면 화면이 추천을 0.05초마다 다시 묻는다 (최대 10초)
JOIN_PER_MIN = 60                          # 발표장처럼 여럿이 같은 IP를 쓰는 경우를 막지 않을 만큼
PROXY_HEADERS = ("Cf-Connecting-Ip", "X-Forwarded-For", "Forwarded")


STATIC = {".html": "text/html", ".css": "text/css", ".js": "text/javascript"}


def static_file(path: str) -> Path | None:
    """화면 파일. web/ 안에 실제로 있는 파일의 목록에서만 고르므로 밖의 파일은 나가지 않는다."""
    if path == "/":
        path = "/index.html"
    return next((p for p in WEB.rglob("*") if p.suffix in STATIC and p.is_file()
                 and path == "/" + p.relative_to(WEB).as_posix()), None)


class Bad(Exception):
    def __init__(self, msg: str, code: int = 400):
        super().__init__(msg)
        self.code = code


def check_event(body: dict, known: set[str]) -> dict:
    """앱이 보낸 이벤트를 검사해 Kafka에 넣을 모양으로 만든다."""
    if not isinstance(body, dict):
        raise Bad("JSON 객체가 아니다")
    user, typ, sym = body.get("user"), body.get("type"), body.get("symbol")
    surface, origin, meta = body.get("surface", "detail"), body.get("origin", "human"), body.get("meta") or {}
    if not all(isinstance(x, str) for x in (user, typ, sym, surface, origin)):
        raise Bad("user, type, symbol, surface, origin은 문자열")
    if not USER_RE.fullmatch(user):
        raise Bad("user는 영문·숫자·_- 1~32자")
    if typ not in TYPES:
        raise Bad("type이 틀렸다")
    if sym not in known:
        raise Bad("모르는 종목")
    if surface not in SURFACES or origin not in ORIGINS:
        raise Bad("surface 또는 origin이 틀렸다")
    if not isinstance(meta, dict):
        raise Bad("meta는 객체여야 한다")
    return {"event_id": str(uuid.uuid4()), "user_id": user, "type": typ, "symbol": sym, "surface": surface,
            "origin": origin, "meta": meta, "recv_ts": int(time.time() * 1000)}


def user_token(token: str | None, user: str) -> str:
    """서명한 사용자 토큰. 주인 토큰이 없으면(이 PC에서만 쓸 때) 고정된 열쇠로 서명한다. 그때는 밖에서 온 요청을 어차피 받지 않는다."""
    return f"{user}.{hmac.new((token or 'local').encode(), f'user:{user}'.encode(), 'sha256').hexdigest()[:32]}"


def reachable(token: str | None, headers, client_ip: str) -> bool:
    """주인 토큰이 없으면 이 PC에서 직접 온 요청만 받는다."""
    return bool(token) or (client_ip in ("127.0.0.1", "::1") and not any(headers.get(h) for h in PROXY_HEADERS))


def caller(token: str | None, headers, client_ip: str) -> str | None:
    """누가 불렀나. ""는 주인(사용자 이름을 요청에서 고른다), u_...는 첫 화면에서 들어온 사용자, None은 거절."""
    if not reachable(token, headers, client_ip):
        return None
    got = headers.get("Authorization", "").removeprefix("Bearer ").encode()
    user = got.partition(b".")[0].decode("ascii", "replace")
    if USER_RE.fullmatch(user) and hmac.compare_digest(got, user_token(token, user).encode()):
        return user
    return "" if not token or hmac.compare_digest(got, token.encode()) else None


class Limit:
    """1분 단위 요청 수 제한 (메모리)."""
    def __init__(self):
        self.minute, self.n, self.lock = 0, {}, threading.Lock()

    def check(self, key: str, most: int) -> None:
        with self.lock:
            m = int(time.time() // 60)
            if m != self.minute:
                self.minute, self.n = m, {}
            self.n[key] = self.n.get(key, 0) + 1
            if self.n[key] > most:
                raise Bad("요청이 너무 많다. 1분 뒤에 다시", 429)


def ko_matches(ko: dict[str, str], q: str) -> tuple[list[str], list[str]]:
    """한글 이름으로 찾기. (이름이나 괄호 안 다른 이름이 정확히 맞는 종목, 이름에 들어 있는 종목). 띄어쓰기는 무시한다."""
    flat = lambda s: s.replace(" ", "").lower()
    q = flat(q)
    hit = {s: flat(n) for s, n in ko.items() if q and q in flat(n)}
    return [s for s, n in hit.items() if q in re.split(r"[()]", n)], list(hit)


def tidy(name: str) -> str:
    """'NIO Inc. American depositary shares, each ...' → 'NIO Inc.'"""
    return re.sub(r"\s+(American Depositary|Class [A-Z]\b).*$", "", name, flags=re.I) or name


class Api:
    def __init__(self):
        from confluent_kafka import Producer
        Store().close()                                       # 표와 토픽이 없으면 만든다
        ensure_topic()
        self.p = Producer({"bootstrap.servers": C.KAFKA, "linger.ms": 0, "enable.idempotence": True,
                           "message.timeout.ms": 5000})
        self.featured = json.loads(FEATURED.read_text(encoding="utf-8"))
        self.ko = {s: n for g in self.featured["groups"] for s, n in g["items"].items() if n}
        self.names: dict[str, str] = {}
        self.cls: dict[str, str] = {}
        self.known: set[str] = set()
        self.loaded = 0.0
        self.lock = threading.Lock()

    @staticmethod
    def db() -> psycopg.Connection:
        return psycopg.connect(DSN, autocommit=True, connect_timeout=5)

    def load_names(self) -> None:
        with self.lock:
            if time.time() - self.loaded < 600 and self.known:
                return
            with self.db() as c:
                self.cls = dict(c.execute("SELECT symbol, asset_class FROM symbol_ref").fetchall())
                self.known = set(self.cls)
                self.names = {s: tidy(n) for s, n in c.execute("SELECT symbol, name FROM symbol_name")} | self.ko
            self.loaded = time.time()

    def worker(self, path: str, **q) -> dict:
        try:
            with urllib.request.urlopen(f"{WORKER}{path}?{urllib.parse.urlencode(q)}", timeout=10) as r:
                return json.load(r)
        except (urllib.error.URLError, OSError) as e:
            raise Bad("벡터 워커에 연결하지 못했다", 502) from e

    def named(self, items: list[dict]) -> list[dict]:
        return [x | {"name": self.names.get(x["symbol"], "")} for x in items]

    # ---------- 조회 ----------
    def home(self) -> dict:
        """첫 화면: 대표 종목, 크게 움직인 종목, 분야별 종목. 지금(또는 마지막 장에) 비교할 수 있는 종목만 낸다.
        크게 움직인 미국 주식은 분야 목록의 종목에서 고른다 (전체에서 고르면 이름 모를 종목과 레버리지 ETF가 채운다)."""
        m = self.worker("/moves")
        ret = {s: r for s, r in m.pop("items").items() if s in self.known}
        item = lambda s: {"symbol": s, "name": self.names.get(s, ""), "asset_class": self.cls[s], "ret60": ret[s]}
        groups = [{"name": g["name"], "items": [item(s) for s in g["items"] if s in ret]} for g in self.featured["groups"]]
        stocks = {x["symbol"] for g in groups if g["name"] != "ETF" for x in g["items"] if x["asset_class"] != "crypto"}
        top = lambda syms: [item(s) for s in sorted(syms, key=lambda s: (-abs(ret[s]), s))[:5]]
        return m | {"popular": [item(s) for s in self.featured["popular"] if s in ret],
                    "movers": {"us": top(stocks), "crypto": top([s for s in ret if self.cls[s] == "crypto"])},
                    "groups": [g for g in groups if g["items"]]}

    def symbols(self, q: str) -> dict:
        """코드나 이름으로 찾기. 코드나 이름이 정확히 맞는 것을 맨 앞에, 그다음은 벡터를 만드는 종목(in_universe)."""
        q = q.strip()
        if not q:
            return {"results": []}
        like = re.sub(r"([\\%_])", r"\\\1", q) + "%"
        exact, part = ko_matches(self.ko, q)
        with self.db() as c:
            rows = c.execute("""SELECT r.symbol, r.asset_class, r.in_universe, coalesce(n.name, '') FROM symbol_ref r
                                LEFT JOIN symbol_name n USING (source, symbol)
                                WHERE r.symbol ILIKE %(any)s OR n.name ILIKE %(any)s OR r.symbol = ANY(%(part)s)
                                ORDER BY (upper(r.symbol) IN (upper(%(q)s), 'KRW-' || upper(%(q)s))
                                          OR n.name = %(q)s OR r.symbol = ANY(%(exact)s)) IS TRUE DESC, r.in_universe DESC,
                                         r.symbol = ANY(%(part)s) DESC, r.asset_class,
                                         (r.symbol ILIKE %(pre)s OR n.name ILIKE %(pre)s) IS TRUE DESC, length(r.symbol), r.symbol
                                LIMIT 20""", {"any": "%" + like, "pre": like, "q": q, "exact": exact, "part": part}).fetchall()
        return {"results": [{"symbol": s, "asset_class": a, "in_universe": u, "name": self.names.get(s, n)} for s, a, u, n in rows]}

    def symbol(self, sym: str, user: str, at: str) -> dict:
        r = self.worker("/symbol", symbol=sym, at=at)
        with self.db() as c:
            w = c.execute("SELECT 1 FROM user_watch WHERE user_id = %s AND symbol = %s", (user, sym)).fetchone()
        return r | {"name": self.names.get(sym, ""), "watched": w is not None}

    def rarity(self, sym, at):
        query = urllib.parse.urlencode({"symbol": sym, "at": at})
        try:
            with urllib.request.urlopen(f"{RARITY}/rarity?{query}", timeout=5) as response:
                result = json.load(response)
        except (OSError, ValueError) as e:
            raise Bad("과거 사례 서비스에 연결할 수 없습니다. 잠시 후 다시 시도해 주세요.", 502) from e
        result["name"] = self.names.get(sym, "")
        if "cases" in result:
            result["cases"] = self.named(result["cases"])
        return result

    def similar(self, sym: str, k: int, at: str) -> dict:
        r = self.worker("/similar", symbol=sym, k=k, at=at)
        return r | {"results": self.named(r.get("results", [])), "same_underlying": self.named(r.get("same_underlying", []))}

    def recommend(self, user: str, k: int, include_seen: bool, after: str, at: str, basis: str = "watch") -> dict:
        """basis: watch(기능 3-1, 관심 종목 기준) | recent(기능 3-2, 최근에 연 종목 RECENT_N개 기준).
        after: 방금 보낸 이벤트 id. 그 이벤트가 DB에 들어간 뒤의 추천인지 applied로 알려 준다 (걸린 시간 측정)."""
        since = int(time.time() * 1000) - SEEN_MS
        with self.db() as c, c.transaction():
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")      # applied와 기준 종목을 같은 시점에서 읽는다
            applied = not after or c.execute("SELECT 1 FROM user_event WHERE event_id = %s", (after,)).fetchone() is not None
            if basis == "recent":
                base = [r[0] for r in c.execute("""SELECT symbol FROM user_event WHERE user_id = %s AND type = 'view' AND recv_ts > %s
                                                   GROUP BY symbol ORDER BY max(recv_ts) DESC, symbol LIMIT %s""", (user, since, RECENT_N))]
            else:
                base = [r[0] for r in c.execute("SELECT symbol FROM user_watch WHERE user_id = %s ORDER BY added_ts, symbol", (user,))]
            seen = [] if include_seen else [r[0] for r in c.execute(
                "SELECT DISTINCT symbol FROM user_event WHERE user_id = %s AND type = 'view' AND recv_ts > %s", (user, since))]
        r = self.worker("/recommend", symbols=",".join(base), exclude=",".join(seen), k=k, at=at) if base else \
            {"used": [], "unavailable": [], "candidates": 0, "results": []}
        res = [x | {"because_name": self.names.get(x["because"], "")} for x in self.named(r["results"])]
        named = self.named([{"symbol": s} for s in base])
        return r | {"applied": applied, "basis": basis, "seen": len(set(seen) - set(base)), "results": res,
                    "base": named, "watch": named if basis == "watch" else []}

    def log(self, user: str) -> dict:
        with self.db() as c:
            ev = c.execute("""SELECT type, symbol, surface, origin, meta, recv_ts, applied_ts - recv_ts FROM user_event
                              WHERE user_id = %s ORDER BY recv_ts DESC LIMIT 50""", (user,)).fetchall()
            ms = [r[0] for r in c.execute("""SELECT (meta->>'ms')::float FROM user_event WHERE user_id = %s
                                             AND type = 'rec_reflected' AND jsonb_typeof(meta->'ms') = 'number' ORDER BY 1""", (user,))]
        pct = lambda p: ms[min(len(ms) - 1, int(p * len(ms)))] if ms else None
        return {"events": [dict(zip(("type", "symbol", "surface", "origin", "meta", "ts", "apply_ms"), r)) | {"name": self.names.get(r[1], "")} for r in ev],
                "reflect": {"n": len(ms), "p50_ms": pct(0.5), "p95_ms": pct(0.95)}}

    # ---------- 사용자 ----------
    def join(self, body: dict) -> dict:
        name = body.get("name") if isinstance(body, dict) else None
        name = name.strip() if isinstance(name, str) else ""
        if not 1 <= len(name) <= NAME_MAX or not name.isprintable():
            raise Bad(f"이름은 1~{NAME_MAX}자")
        user = "u_" + secrets.token_hex(6)
        with self.db() as c:
            c.execute("INSERT INTO app_user (user_id, name, created_ts) VALUES (%s, %s, %s)", (user, name, int(time.time() * 1000)))
        return {"user": user, "name": name}

    # ---------- 이벤트 ----------
    def event(self, body: dict) -> dict:
        e = check_event(body, self.known)
        done, err = threading.Event(), []

        def cb(er, _m):
            err.append(er)
            done.set()

        self.p.produce(C.T_USER, json.dumps(e, ensure_ascii=False).encode(), e["user_id"].encode(), on_delivery=cb)
        t_end = time.time() + 6
        while not done.is_set() and time.time() < t_end:
            self.p.poll(0.05)
        if not err or err[0] is not None:
            raise Bad("이벤트를 Kafka에 넣지 못했다", 503)
        return {"event_id": e["event_id"]}


def make_handler(api: Api, token: str | None, origins: set[str]):
    limit = Limit()

    class H(BaseHTTPRequestHandler):
        user = ""                                            # 첫 화면에서 들어온 사용자의 ID. 주인이면 ""

        def log_message(self, *a):
            pass

        def _send(self, code: int, data: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            o = self.headers.get("Origin")
            if o in origins:
                self.send_header("Access-Control-Allow-Origin", o)
                self.send_header("Vary", "Origin")
                self.send_header("Access-Control-Allow-Headers", "Authorization, Content-Type")
                self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.end_headers()
            self.wfile.write(data)

        def _json(self, code: int, body: dict) -> None:
            self._send(code, json.dumps(body, ensure_ascii=False).encode(), "application/json; charset=utf-8")

        def _run(self, fn, public: bool = False) -> None:
            try:
                ip = self.client_address[0]
                if public:
                    if not reachable(token, self.headers, ip):
                        raise Bad("밖에서 온 요청은 받지 않는다", 401)
                    limit.check("ip " + self.headers.get("Cf-Connecting-Ip", ip), JOIN_PER_MIN)
                else:
                    who = caller(token, self.headers, ip)
                    if who is None:
                        raise Bad("접근 토큰이 틀렸다", 401)
                    self.user = who
                    if who:
                        limit.check(who, USER_PER_MIN)
                    api.load_names()
                code, body = 200, fn()
            except Bad as e:
                code, body = e.code, {"error": str(e)}
            except psycopg.OperationalError:
                code, body = 503, {"error": "DB에 연결하지 못했다"}
            except Exception as e:                           # 요청 하나의 오류로 서버가 멈추지 않게
                print(f"[api] {self.path.split('?')[0]} {type(e).__name__}: {e}", file=sys.stderr, flush=True)
                code, body = 500, {"error": "서버 오류"}
            self._json(code, body)

        def do_OPTIONS(self):
            self._send(204, b"", "text/plain")

        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
            if not u.path.startswith("/api/"):
                f = static_file(u.path)
                return self._send(200, f.read_bytes(), STATIC[f.suffix] + "; charset=utf-8") if f else \
                    self._json(404, {"error": "없는 주소"})

            def user():
                if self.user:
                    return self.user
                if not USER_RE.fullmatch(q.get("user", "")):
                    raise Bad("user는 영문·숫자·_- 1~32자")
                return q["user"]

            def k():
                try:
                    return min(max(int(q.get("k", "10")), 1), 50)
                except ValueError as e:
                    raise Bad("k는 숫자") from e

            def at():
                if q.get("at", "auto") not in ("auto", "now", "close"):
                    raise Bad("at은 auto, now, close 중 하나")
                return q.get("at", "auto")

            def basis():
                if q.get("basis", "watch") not in ("watch", "recent"):
                    raise Bad("basis는 watch, recent 중 하나")
                return q.get("basis", "watch")

            routes = {"/api/home": lambda: api.home(),
                      "/api/symbols": lambda: api.symbols(q.get("q", "")),
                      "/api/symbol": lambda: api.symbol(q.get("symbol", ""), user(), at()),
                      "/api/similar": lambda: api.similar(q.get("symbol", ""), k(), at()),
                      "/api/rarity": lambda: api.rarity(q.get("symbol", ""), at()),
                      "/api/recommend": lambda: api.recommend(user(), k(), q.get("seen") == "1", q.get("after", ""), at(), basis()),
                      "/api/log": lambda: api.log(user())}
            fn = routes.get(u.path)
            return self._run(fn) if fn else self._json(404, {"error": "없는 주소"})

        def do_POST(self):
            def go():
                if self.path not in ("/api/events", "/api/join"):
                    raise Bad("없는 주소", 404)
                # JSON만 받는다: 다른 사이트가 몰래 보내는 요청은 브라우저가 사전 확인(CORS)에서 막는다
                if self.headers.get("Content-Type", "").split(";")[0].strip() != "application/json":
                    raise Bad("Content-Type은 application/json", 415)
                n = self.headers.get("Content-Length", "")
                if not n.isdigit() or int(n) > MAX_BODY:
                    raise Bad("본문이 없거나 너무 크다", 413)
                try:
                    body = json.loads(self.rfile.read(int(n)))
                except ValueError as e:
                    raise Bad("JSON이 아니다") from e
                if self.path == "/api/join":
                    r = api.join(body)
                    return r | {"token": user_token(token, r["user"])}
                if self.user and isinstance(body, dict):
                    body |= {"user": self.user, "origin": "human"}
                return api.event(body)
            self._run(go, public=self.path == "/api/join")

    return H


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8790)
    a = ap.parse_args()
    vals = {**C.env_file_values(), **os.environ}
    token = vals.get("MARKET_API_TOKEN") or None
    origins = {o.strip().rstrip("/") for o in vals.get("MARKET_API_ORIGINS", "").split(",") if o.strip()}
    if a.host not in ("127.0.0.1", "localhost") and not token:
        raise SystemExit("밖에서 접속하게 열려면 MARKET_API_TOKEN이 있어야 한다")
    srv = ThreadingHTTPServer((a.host, a.port), make_handler(Api(), token, origins))
    print(f"[api] http://localhost:{a.port}  토큰 {'있음' if token else '없음 (이 PC에서만)'}, 허용 화면 {sorted(origins) or '같은 주소만'}",
          flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
