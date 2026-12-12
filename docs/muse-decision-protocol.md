# Muse 판단 연동 규약

Muse(클라우드)가 매수·매도 판단을 내리고, 맥 미니의 감시 프로그램이 로컬 주문 API를 호출해 실행한다.

## 파일

| 파일 | 작성자 | 용도 |
| --- | --- | --- |
| `state/muse-decision.json` | Muse | 판단 1건. 감시 프로그램이 읽는다. |
| `state/muse-state.json` | 감시 프로그램 | 마지막 실행 결과와 heartbeat. Muse가 읽는다. |
| `state/muse-decisions.sqlite3` | 감시 프로그램 | 주문 전 확정 기록한 판단 ID와 결과. 재시작 후에도 유지한다. |
| `state/muse-stop` | Muse 또는 사용자 | 존재하면 매수 거부. 매도는 계속 허용. |
| `state/muse-watcher.log` | 감시 프로그램 | 실행 로그. |

## 판단 파일 형식

```json
{
  "id": "20261212-0001-a1b2c3d4",
  "action": "buy",
  "symbol": "KRW-BTC",
  "reason": "5분봉 상승 모멘텀",
  "issued_at": "2026-12-12T00:00:00+09:00",
  "issued_by": "muse"
}
```

- `id`는 유일해야 한다. 같은 `id`는 두 번 실행하지 않는다.
- 시간대가 있는 발행 시각을 요구한다. 현재보다 미래이거나 10분이 지난 판단은 건너뛴다.
- `action`은 `buy`, `sell`, `hold` 중 하나다. `hold`는 주문 없이 기록만 한다.
- `symbol`은 `KRW-BTC`만 허용한다. 다른 종목이면 거부한다.

## 상태 파일 형식

```json
{
  "last_decision_id": "20261212-0001-a1b2c3d4",
  "last_action": "buy",
  "last_result": {"http": 202, "status": "accepted", "message": "...", "order_id": "..."},
  "last_executed_at": "2026-12-12T00:00:05+09:00",
  "watcher_heartbeat": "2026-12-12T00:00:10+09:00",
  "api_port": 18773
}
```

## 감시 프로그램

- 위치: `scripts/muse_watcher.py` (표준 라이브러리만 사용)
- 5초마다 판단 파일을 확인한다.
- 프로젝트의 릴리스 바이너리(`target/release/upbit local-api-config`)로 설정의 포트와 스키마를 읽는다. 서비스가 만든 소유자 전용 HTTP 헤더 파일이 필요하다. 포트가 꺼져 있거나 설정·토큰을 읽을 수 없으면 주문을 거부한다.
- `unknown` 결과나 연결 끊김 시에는 재호출하지 않는다. 주문이 이미 접수됐을 수 있기 때문이다. 주문 전에 판단 ID를 SQLite에 커밋한다. 결과 기록 전에 중단된 판단은 `unknown`으로 보존한다. `/muse/buy`와 `/muse/sell`은 서비스 내부에서 BTC 보유 여부를 검사하며 다른 종목을 교체하거나 매도하지 않는다.
- 시작: `cd /Users/jklee/JAYK/Project/money-project/upbit && nohup python3 scripts/muse_watcher.py > state/muse-watcher.out 2>&1 &`
- 중지: 프로세스를 종료한다. `state/muse-stop` 파일을 만들면 매수만 중단된다.
