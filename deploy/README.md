# 서버 배포 (AWS EC2 t4g.large, Ubuntu 24.04 Arm, 시드니)

수집기·bar_builder·Postgres·Kafka·Debezium·벡터 워커·Qdrant를 한 서버에서 돈다. 보안 그룹은 SSH(22, 내 IP)만 연다.
시드니에서 업비트(200)·Alpaca(401, 키 없이 요청)에 닿는 것을 확인했다 (2026-11-26).

## 1. 코드 받기
```bash
git clone https://github.com/thinkgogo0627/vectordb_conference.git
cd vectordb_conference
```

## 2. Alpaca 키 넣기 (서버에서 직접)
```bash
nano .env          # 아래 두 줄을 넣고 저장. R2 등 다른 키는 넣지 않는다
# ALPACA_API_KEY_ID=...
# ALPACA_API_SECRET_KEY=...
```

## 3. 준비 (가상환경, 패키지, Postgres·Kafka·Debezium, systemd 템플릿)
```bash
bash deploy/setup.sh
```

## 4. 수집기와 1분봉 정규화 시작 (24시간)
```bash
sudo systemctl enable --now market@upbit_collector market@alpaca_collector market@bar_builder
journalctl -u market@bar_builder -f        # Ctrl+C로 빠져나온다
```

## 5. 과거 데이터·평소 값 (한 번, tmux 안에서)
업비트 약 12분, Alpaca 약 1시간. 접속이 끊겨도 계속 돌도록 tmux에서 돌린다.
```bash
tmux new -s backfill
.venv/bin/python -m market.backfill upbit --days 7 --top 150 && .venv/bin/python -m market.backfill upbit-gap --hours 2 && .venv/bin/python -m market.backfill alpaca --days 20
# Ctrl+B 다음 D로 빠져나오고, tmux attach -t backfill 로 다시 본다
```

## 6. CDC 등록과 벡터 워커 (과거 데이터를 다 넣은 뒤)
```bash
.venv/bin/python -m market.pairs build                  # 같은 기초자산 쌍 (BTC ↔ IBIT)과 평소 짝. 출력의 상관 분포를 확인
.venv/bin/python -m market.cdc register
sudo systemctl enable --now market@vector_worker
.venv/bin/python -m market.similar KRW-BTC
```

## 7. R2 보관 (원천 메시지 + Postgres 일일 덤프)
`.env`에 R2 설정 4줄을 더한다 (로컬 `.env`나 Cloudflare 대시보드에서 직접 복사):
```bash
nano .env
# S3_ENDPOINT=https://<계정ID>.r2.cloudflarestorage.com
# S3_BUCKET=...
# S3_ACCESS_KEY=...
# S3_SECRET_KEY=...
```
```bash
git pull && bash deploy/setup.sh                       # 새 패키지(boto3, pyarrow)와 백업 타이머 등록
.venv/bin/python -m market.r2 ls market/                # R2 접속 확인
sudo systemctl enable --now market@archiver market-pgbackup.timer
bash deploy/pg_backup.sh                                # 덤프 한 번 바로 올려 보기
.venv/bin/python -m market.r2 ls market/
```
- 원천 메시지: `market/raw/<토픽>/date=YYYY-MM-DD/p<파티션>-<첫 오프셋>-<끝 오프셋>.parquet`, 10분마다.
  올리기에 성공한 뒤에만 Kafka 오프셋을 커밋하므로 빠지는 메시지는 없고, 중복은 (토픽, 파티션, offset)으로 걸러 낸다.
- Postgres: 매일 22:00 UTC에 `market/pgdump/YYYY-MM-DD.dump`, 최근 3개만 남긴다.

## 8. 기능 3과 앱 API
```bash
.venv/bin/python -m market.names                       # 종목 이름 (한 번)
sudo systemctl restart market@vector_worker            # /recommend가 들어간 새 코드
sudo systemctl enable --now market@session_worker market@api
curl -s "http://127.0.0.1:8790/api/symbols?q=NVDA"
```
- API는 서버 안(127.0.0.1:8790)에서만 듣는다. 보안 그룹은 그대로 둔다.
- 밖으로 열기 전에 `.env`에 `MARKET_API_TOKEN`(긴 무작위 값)과 `MARKET_API_ORIGINS`(화면 주소)를 넣고 `market@api`를 재시작한다.
  토큰이 없으면 터널을 거친 요청은 모두 거절된다.
- 토큰이 있으면 **주소를 아는 사람은 누구나** 첫 화면에서 이름을 적고 들어온다. 사용자마다 ID(`u_...`)가 따로 생겨 기록이 섞이지 않는다.
  주인 토큰은 나눠 주지 않는다. 이것을 바꾸면 들어와 있던 사용자가 모두 끊긴다.
- 임시 주소로 열기 (다시 켜면 주소가 바뀌고, 브라우저에 저장된 사용자도 새로 시작한다):
```bash
sudo systemd-run --unit=market-tunnel --collect cloudflared tunnel --url http://127.0.0.1:8790
sudo journalctl -u market-tunnel --no-pager | grep -o 'https://[a-z0-9-]*\.trycloudflare\.com' | tail -1
sudo systemctl stop market-tunnel                              # 끄기
```
- 사용자별 기록 수:
```bash
docker compose -f deploy/docker-compose.server.yml exec postgres psql -U exp -d exp -c "SELECT a.name, a.user_id, count(e.*) AS events, count(*) FILTER (WHERE e.type='view') AS views, count(*) FILTER (WHERE e.type='watch_add') AS adds, count(DISTINCT e.symbol) AS symbols FROM app_user a LEFT JOIN user_event e USING (user_id) GROUP BY 1, 2 ORDER BY 3 DESC"
```

## 9. Qdrant 검색 (기능 1·3)
벡터 워커가 만든 벡터를 `qdrant_sync`가 Qdrant에 복제하고, 유사 종목·추천 검색은 Qdrant로 한다.
워커는 기본으로 `127.0.0.1:6333`의 Qdrant를 쓰므로, 이 절을 하지 않으면 매번 연결에 실패해서 NumPy로 검색한다 (결과는 같다).
아래 순서대로 한다. 워커를 먼저 재시작해야 복제기가 읽을 `/internal/vector-*` 경로가 생긴다.
```bash
git pull
docker compose -f deploy/docker-compose.server.yml --profile shadow up -d qdrant   # setup.sh는 Qdrant를 켜지 않는다
curl -s http://127.0.0.1:6333/readyz                                              # "all shards are ready"
sudo systemctl restart market@vector_worker
sudo systemctl enable --now market@qdrant_sync
journalctl -u market@qdrant_sync -n 20 --no-pager      # "now ... total=... upsert=..." 줄이 나오면 복제 중
```
- Qdrant는 서버 안(127.0.0.1:6333)에서만 듣는다. 보안 그룹은 그대로 둔다. 데이터는 `qdrantdata` 볼륨에 남는다.
- Qdrant로 처리한 검색 수 확인. `search_qdrant`가 늘면 Qdrant, `search_numpy`가 늘면 NumPy로 처리한 것이다.
  매분 벡터가 바뀐 직후 복제가 끝날 때까지 1~2초는 NumPy로 처리한다.
```bash
curl -s http://127.0.0.1:8780/status | python3 -c "import json,sys; print({k: v for k, v in json.load(sys.stdin)['stats'].items() if k.startswith('search_')})"
```
- 기능 2를 운영 중이면 Qdrant는 계속 켜 둔다. 아래 중단 절차는 기능 2를 사용하지 않을 때만 적용한다. 기능 1·3은 NumPy로 전환된다.
```bash
sudo systemctl disable --now market@qdrant_sync
docker compose -f deploy/docker-compose.server.yml --profile shadow stop qdrant
```

## 10. 과거 사례 검색 (기능 2)

9절의 Qdrant를 그대로 쓴다. 추가 패키지나 별도 컨테이너는 필요 없다. 아래는 최초 배포 또는 기존 NumPy 버전에서 한 번만 실행한다.
미국 장이 닫힌 시간에 디스크와 메모리 여유를 보고 시작한다. `nice`는 빌드 프로세스에만 적용되며 Qdrant의 인덱스 구축 자원은 별도다.
서비스와 일회성 작업 중 하나만 실행한다. 작업 대상은 `market_history_crypto`, `market_history_us`이며 입력에 없는 과거 포인트는 정리한다.

```bash
cd ~/vectordb_conference
curl -fsS http://127.0.0.1:6333/readyz
df -h /
free -h
sudo systemctl stop market@rarity
if [ -s data/market/rarity.npz ]; then
  nice -n 19 .venv/bin/python -m market.rarity migrate
else
  nice -n 19 .venv/bin/python -m market.rarity build
fi
```

이관은 이전 파일을 그대로 남기고 표본 거리를 Qdrant에서 다시 계산한다. 파일이 오래됐거나 평소 값이 바뀌었다면 `build`를 사용한다.
위 작업이 성공하고 자산별 구간 수가 로그에 나온 뒤 실행한다. 첫 배포에서만 새 API 경로를 위해 워커와 API를 재시작한다.

```bash
sudo systemctl restart market@vector_worker market@api
sudo systemctl enable --now market@rarity
sudo systemctl set-property market@rarity MemoryMax=1G
journalctl -u market@rarity -n 20 --no-pager
curl -fsS http://127.0.0.1:8781/status | python3 -m json.tool
curl -fsS 'http://127.0.0.1:8781/rarity?symbol=KRW-BTC&at=auto' | python3 -m json.tool
```

`backend`는 `qdrant`, `refresh_failed`는 false인지 확인한다. `history`의 각 자산에 `windows`와 `samples`가 있어야 희귀도를 계산할 수 있다.
상태 파일에는 벡터가 없다. Qdrant 볼륨을 잃으면 PostgreSQL에서 재구축한다. 서비스 메모리 상한은 Qdrant 컨테이너에 적용되지 않는다.

## 머지한 것을 서버에 반영하기
서버는 `master`를 받는다. 처음 한 번만 `git switch master`를 한다 (전에는 `feat/market-collector`를 받았다).
```bash
git pull
sudo systemctl restart market@api                      # PR 설명의 "서버에 반영할 때 필요한 것"에 적힌 서비스만
```
- 화면 주소는 바뀌지 않는다 (`market-tunnel`은 따로 돈다). 서버를 재부팅하거나 `market-tunnel`을 다시 켜면 바뀌므로, 공유하는 동안에는 재부팅과 `apt upgrade`를 하지 않는다.
- 되돌리기: `git log --oneline -5`로 이전 커밋을 찾아 `git switch --detach <커밋>` 하고 재시작한다. 다시 최신으로는 `git switch master`.

## 운영
- 상태: `systemctl status 'market@*'`, `docker compose -f deploy/docker-compose.server.yml --profile shadow ps`
- 로그: `journalctl -u market@<이름> -f`
- 코드 갱신: `git pull && sudo systemctl restart 'market@*'`
- 서버 시계는 Amazon Time Sync(chrony)로 맞춰진다 (`timedatectl`로 확인). 로컬 PC처럼 시계가 어긋나 CDC가 늦어지는 문제는 없어야 한다.
- 비용: 월 한도 90달러. 발표가 끝나면 인스턴스를 **종료(Terminate)**한다.
