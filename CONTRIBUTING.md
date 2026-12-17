# 같이 작업하기

대상은 `market/`(파이프라인과 API)과 `web/`(화면)이다. 기능 설명은 [market/README.md](market/README.md), 설계는 [docs/design/market-reco.md](docs/design/market-reco.md)에 있다.

## 꼭 지킬 것
- **서버와 같은 Alpaca 키로 `alpaca_collector`를 켜지 않는다.** 키 하나에 연결이 1개라 서버의 미국 주식 수집이 끊긴다.
- `.env`, 키 파일(`.pem`), 토큰은 커밋하지 않고 채팅에도 올리지 않는다.
- 서버 접속과 반영은 서버 담당 한 사람만 한다. PR을 머지해도 서버는 저절로 바뀌지 않는다.
- `docs/purpose/`는 고치지 않는다.

## 어디를 고치나
| 맡은 일 | 주로 고치는 곳 |
|---|---|
| 기능 2 (희귀도, 과거 사례) | 새 파일 `market/rarity.py`, `web/js/feature2.js`, `tests/test_market_rarity.py` |
| 화면 다듬기 | `web/style.css`, `web/js/feature1.js`, `web/js/feature3.js` |
| 종목의 한글 이름과 분야 | `market/featured.json` |

여럿이 같이 쓰는 파일은 고치기 전에 서로 알린다: `web/index.html`, `web/js/common.js`, `web/js/app.js`, `market/api.py`, `market/vector_worker.py`, `market/schema.sql`.

새 화면을 더하는 방법: `web/js/`에 파일을 만들고, `web/js/app.js`의 `ROUTES`와 `web/index.html`의 `nav`·`script`에 한 줄씩 넣는다. 빌드는 없다.

**기능 2를 맡았으면 [docs/design/feature2-rarity.md](docs/design/feature2-rarity.md)부터 읽는다.** 범위(최근 1개월), 응답 모양, 만드는 순서, 일정, 완료 기준이 있다. 화면 담당은 [예시 응답](docs/design/feature2-sample.json)으로 바로 시작할 수 있다.

## 내 PC에서 켜기 (코인만, 키 필요 없음)
필요한 것: Python 3.11 이상, Docker Desktop.

```bash
git clone https://github.com/thinkgogo0627/vectordb_conference.git
cd vectordb_conference
python -m venv .venv
source .venv/bin/activate            # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r deploy/requirements-server.txt pytest==9.2.0
docker compose -f docker-compose.exp.yml up -d --wait postgres kafka connect qdrant
```

처음 한 번, 과거 데이터를 넣는다:
```bash
python -m market.backfill upbit --days 2 --top 40
python -m market.names upbit
python -m market.pairs build
python -m market.cdc register
```

그다음부터는 이것만 하면 된다. 화면은 http://localhost:8790 이고, 끌 때는 Ctrl+C를 누른다.
```bash
python -m market.backfill upbit-gap --hours 2      # 꺼 둔 동안 빈 최근 시세 메우기
python -m market.dev
```

- 화면 파일(`web/`)은 고치고 새로고침하면 바로 보인다. 파이썬 파일은 `market.dev`를 다시 켠다.
- 미국 주식은 나오지 않는다. 필요하면 **본인이 만든** Alpaca 계정의 키를 본인 `.env`에 넣고 `python -m market.backfill alpaca --days 20`(약 1시간), `python -m market.names`, `python -m market.pairs build`를 실행한다. 그러면 "마지막 미국 장" 화면이 나온다.

## 브랜치와 PR
1. `master`에서 브랜치를 딴다: `git switch master && git pull && git switch -c feat/rarity`
2. 올리기 전에 테스트한다: `python -m pytest -q tests/test_market_*.py`
3. PR을 `master`로 올린다. 2번 테스트가 통과한 것을 PR 설명에 적고, 한 사람 이상이 보고 머지한다.
4. **`docs/worklog.md`는 PR에서 고치지 않는다.** 모두가 파일 끝에 쓰면 매번 충돌한다. PR 설명의 양식을 채우면 저장소 담당이 머지한 뒤 옮긴다.

PR은 작게 나눈다. 화면이 바뀌면 폰 크기(375px)와 노트북 크기의 캡처를 붙인다.
