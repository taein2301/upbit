# upbit

업비트 원화 현물용 Rust 거래 서비스다. Telegram에서 종목명이나 코드를 받아 실계좌당 한 종목을 운용하며, 주문과 체결 상태를 PostgreSQL에 보관한다.

**기본 매매 설정은 실매수·실매도 허용, 손절 1%, 익절 1%다.** 계좌에 보유분이 있으면 Telegram 메시지 없이도 시장가 매도가 발생할 수 있다. 조회만 확인하려면 기동 전에 [config.yaml](config.yaml)의 `trading.buy_enabled`와 `trading.sell_enabled`를 모두 `false`로 설정한다.

[Telegram 메시지 발송 조건과 예시](docs/telegram-messages.md)에서 매수·매도 체결, 종목 교체와 손절·익절 알림 및 `전일평가액 : 확인불가` 등 계좌 보고의 표시 형식을 확인할 수 있다.

업비트 공개 WebSocket에서 원화 마켓 체결가·호가를 받고, 인증된 별도 연결에서 내 주문 이벤트를 받습니다. 손절·익절 조건을 감지하면 주문 직전에 REST로 가격과 계좌 상태를 다시 확인합니다. 연결이 끊기면 REST 조회로 감시를 이어가고, 재연결 시 주문과 잔고를 대조합니다.

## 주문과 보고 운영 요약

| 확인할 내용 | 동작과 기록 위치 |
| --- | --- |
| 로컬 매수·매도 | `POST /buy`는 종목과 주문 가능 금액을 기준으로 시장가 매수를 요청한다. `POST /sell`은 단일 보유 종목의 시장가 전량 매도를 요청한다. 호출 방법과 미확정 응답 처리는 [로컬 주문 API 명세](docs/local-order-api.md)를 참고한다. |
| 체결 알림 | 정상 주문 접수와 일반 주문 추적은 서비스 로그에 남긴다. `full` 모드의 매수·매도 체결은 텔레그램으로 보내며, API 매수의 사유는 `API 매수`다. [텔레그램 메시지 예시](docs/telegram-messages.md) |
| 08:40 일일 보고 | 서울 시각 기준 전일 08:40 회차와 비교한다. 해당 분에 검증한 평가액을 DB에 저장하고, 보고서 생성 중 재시작되면 저장한 값을 다시 읽는다. 전일 자료가 없으면 비교 사유를 표시한다. |
| 자정 결산 | 한국 날짜별 체결 건수·금액·수수료와 시작·마감 평가액은 [대시보드 일일 결산](#대시보드-일일-결산)에서 조회한다. |

세 서비스를 함께 설치한 macOS 작업공간에서는 상위 디렉터리의 `./restart-all.sh`로 업비트·키움·토스를 순서대로 재기동한다. 각 서비스의 새 PID와 기동 완료 로그를 확인한 뒤 다음 서비스로 넘어간다.

## 계좌 없이 실행 확인

Rust 2024와 Cargo를 사용하는 Unix 환경에서 실행한다.

```sh
cargo run --locked -- --help
cargo run --locked --features fixture-broker -- replay-quotes --symbol TEST --input docs/fixtures/market-quotes.jsonl
```

예제 호가 네 건의 `valid` 값은 순서대로 `true, false, false, true`다. 이 명령에는 DB와 계좌 자격 정보가 필요 없다.

## 실행 로그

`config.yaml`의 `logging` 설정은 서비스 시작 시 읽습니다. 로그 레벨은 `--verbose`(DEBUG), `--log-level`, `logging.level`, 기존 `app.log_level` 순서로 적용합니다.
`format`에는 `{message}`, `{level}`, `{time}`, `{time:YYYY-MM-DD HH:mm:ss.SSS}`를 쓸 수 있습니다. 예를 들어 `'[{time:HH:mm:ss}][{level}] {message}'`는 `[09:00:00][INFO] 서비스 시작`으로 표시합니다. 중괄호 자체는 `{{`와 `}}`로 씁니다.

텔레그램 명령을 받으면 수신한 내용과 생성한 답장을 INFO로 기록합니다. 발신이 성공하면 텔레그램이 반환한 메시지 번호를, 실패하면 오류를 기록합니다.

서비스는 터미널과 `~/logs/<앱 이름>.log`에 기록합니다. `rotation: "00:00"`은 해당 로컬 시각 이후 첫 기록에서, `rotation: "100 MB"`는 다음 기록을 쓰면 지정 크기를 넘을 때 파일을 교체합니다. `KB/MB/GB`는 1000 단위, `KiB/MiB/GiB`는 1024 단위입니다. 같은 날짜의 보관본에는 일련번호가 붙습니다. `retention: "5 days"`이면 기동·회전 시 로컬 날짜 기준으로 5일보다 오래된 해당 앱의 보관본을 삭제합니다. 일·주 단위를 지정할 수 있고 생략하면 보관본을 유지합니다.

`full` 모드의 체결 알림은 종목 코드와 이름 아래에 사유, 누적 매매금액, 수수료, 현재평가액을 표시합니다. 매도에는 수수료·세금 전 실현손익, 수익률(📈 상승·📉 하락·➖ 보합), 보유시간도 표시합니다. 주문번호는 서비스 로그에서 확인할 수 있습니다.

## 로컬 시장가 주문 API

[API 명세서](docs/local-order-api.md)에서 요청 필드, 응답 상태, 오류 코드와 cURL 예시를 확인할 수 있다.

기본 설정으로 서비스를 시작하면 `127.0.0.1:18773`에서 소유자 전용 Bearer 토큰으로 주문을 받는다. `config.yaml`의 `local_api_port`로 포트를 지정한다. 이 항목을 생략하면 HTTP API를 끈다. 포트 변경은 재시작할 때 적용한다.

| 호출 | 동작 |
| --- | --- |
| `POST /buy` | JSON 본문의 `symbol`로 종목을 지정한다. 주문 가능 금액 전액으로 시장가 매수를 요청한다. 기존에 다른 한 종목을 보유했다면 먼저 전량 매도하고 전량 체결과 빈 잔고를 확인한 뒤 새 종목을 매수한다. 같은 종목을 이미 보유하면 추가 매수 없이 응답한다. |
| `POST /sell` | 본문 없이 호출한다. 보유 중인 한 종목을 시장가로 전량 매도한다. 단일 시장가 주문이 진행 중이면 기존 교체 매수를 해제하고 체결 결과에 따라 남은 수량을 정리한다. 빈 계좌에서는 주문을 생성하지 않는다. |

다음은 실계좌 서비스에 주문을 요청하는 두 가지 독립된 호출 예시다.

```sh
curl --header @state/prod/.control/upbit.http-header --json '{"symbol":"KRW-ETH"}' http://127.0.0.1:18773/buy
```

```sh
curl --header @state/prod/.control/upbit.http-header -X POST http://127.0.0.1:18773/sell
```

응답은 JSON이다. `202 accepted`의 `order_id`는 현재 접수한 주문번호이며, 교체 매수에서는 먼저 접수한 매도 주문번호다. `202 pending`은 기존 주문의 결과를 기다리는 상태이고 `200 unchanged`는 추가 주문이 없는 상태다. 계좌 상태나 매매 설정으로 요청을 거절하면 `409`를 반환한다. 여러 종목을 보유한 계좌에는 기존 단일 종목 운용 제한을 적용한다. `unknown` 응답이나 연결 끊김이 발생하면 다시 호출하기 전에 주문 내역을 확인한다.

## 실계좌 연결

1. `.env.example`을 `.env`로 복사하고 파일 권한을 `chmod 600 .env`로 제한한다. `UPBIT_CREDENTIALS`에는 업비트 API 키 JSON, `UPBIT_DATABASE_URL`에는 PostgreSQL 접속 주소를 넣는다. 실행 스크립트가 이 파일을 읽는다.
2. 운용할 포켓의 키에 `자산조회`, `주문조회`, `주문하기` 권한과 호출 IP를 설정한다. 기동 시 계정의 API 키 목록을 조회하고 각 키의 해시로 PostgreSQL 잠금을 잡는다. 같은 계정의 다른 유효한 키로도 같은 데이터베이스에서 동시에 주문 서비스를 실행할 수 없다. [업비트 API 키 목록 조회](https://docs.upbit.com/kr/reference/list-api-keys)
   기존 키로 기동하면 같은 주문 장부를 연다. 키를 교체하면 새 키로 기존 주문의 요청 식별자와 거래소 주문번호를 대조한다. 확인할 주문이 없는 구형 장부는 기존에 등록한 키를 사용하거나, 이미 포켓 조회가 가능한 키로 기존 메인포켓 UUID를 확인해야 한다. 어느 방법으로도 확인할 수 없으면 기동을 중단한다. 업그레이드 전에는 이전 프로세스를 종료한다. [업비트 개별 주문 조회](https://docs.upbit.com/kr/reference/get-order)
3. PostgreSQL을 시작하고 `./scripts/init-db.sh`로 DB와 주문 테이블을 준비한다. DB와 로그인 역할을 처음 생성해야 한다면 같은 서버의 관리자 접속 주소를 `DB_ADMIN_URL`로 공급할 수 있다. 재실행하면 미적용 마이그레이션을 반영한다.
4. 운영 설정을 확인한 뒤 `./run.sh`로 기동한다. Telegram으로 명령하려면 `telegram.enabled`를 `true`로 설정하고 환경 파일에 전용 봇 토큰과 개인 채팅 ID를 입력한다.

서비스 실행 중 같은 프로젝트 디렉터리의 다른 셸에서 확인한다.

```sh
./run.sh ctl status
./run.sh ctl holdings KRW-BTC
./run.sh ctl quote KRW-BTC
```

기존 `upbit_prod` 스키마를 사용하던 설치는 데몬을 중지하고 같은 DB에서 `ALTER SCHEMA upbit_prod RENAME TO upbit;`을 실행한 뒤 새 설정으로 기동한다. 기존 `.env`의 브로커·Telegram 변수 이름은 `.env.example`과 일치시킨다.

## 주문 동작

| 입력 또는 조건 | 처리 |
| --- | --- |
| `비트코인`, `BTC`, `BTC/KRW` 또는 `KRW-BTC` | 원화 마켓에서 종목을 조회하고, 실계좌가 비어 있으면 주문 가능 현금 전액을 기준으로 시장가 매수 |
| 다른 종목 보유 | 새 종목을 확인한 뒤 기존 종목을 시장가 전량 매도. 전량 체결과 빈 잔고를 확인한 뒤 새 종목을 시장가 매수 |
| 같은 종목 보유 | 보유 수량 유지 |
| `X` | 긴급 시장가 전량 매도. 진행 중인 종목 교체의 후속 매수 해제 |
| 손절·익절 조건 충족 | 브로커의 평균 매입가 대비 최근 체결가로 판정해 시장가 전량 매도 |

업비트는 가용 원화에서 매수 수수료를 확보한 뒤 원 단위로 주문한다. `이더리움`과 `이더리얼`은 모두 `KRW-ETH`로 해석한다. 이름이 모호하거나 여러 종목을 보유하고 있으면 종목 교체를 보류한다. 실계좌 보유량에는 앱에서 직접 매수한 수량도 포함한다.

`strategy.stop_loss_pct`와 `strategy.take_profit_pct`는 각각 양의 퍼센트이며, 한 조건을 끄려면 그 값에 `null`을 지정한다. 손절은 설정 손실률 도달 이하, 익절은 설정 수익률 도달 이상일 때 발동한다. 수수료와 세금은 판정에서 제외한다. 설정을 바꾼 뒤 `./run.sh ctl reload`로 매매 스위치와 손절·익절률을 적용한다. 연결 정보 변경은 재기동이 필요하다.

## 미확정 주문과 복구

추가 주문 전에 `./run.sh ctl status`로 미확정 건수와 차단 사유를 확인한다. 고객 주문 ID로 원주문을 조회해 복구한다. 부분 체결된 자동 매도가 취소되면 확정된 잔량과 손익 조건을 다시 확인한다. 같은 계좌에는 같은 DB와 스키마를 사용한다.

## 개발 검증

DB 스키마를 만들 수 있는 개발 계정과 폐기 가능한 PostgreSQL DB가 필요하다. 테스트는 로컬 HTTP 서버와 기록된 브로커 응답을 사용한다.

```sh
createdb -h localhost upbit_test
export UPBIT_INTEGRATION_DATABASE_URL='postgresql://localhost/upbit_test'
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-targets --all-features --locked
cargo build --release --locked
```

## 총평가액 조회

저장 기준은 원화 잔고(주문 등에 묶인 금액 포함)와 보유 코인의 원화 평가액 합계다. 계좌별 최신 관측값과 관측 시각을 다음과 같이 조회한다.

```sql
SELECT DISTINCT ON (account_key) account_key,
       observed_at AT TIME ZONE 'Asia/Seoul' AS observed_at_kst, equity AS total_equity
FROM upbit.account_valuations
WHERE currency = 'KRW'
ORDER BY account_key, observed_at DESC;
```

## 대시보드 일일 결산

`upbit.daily_settlements`에서 계좌당 하루 한 행을 조회한다. `settlement_date`는 한국 날짜이며, 그날 00:00부터 다음 날 00:00 직전까지 DB에서 확인한 체결을 합산한다. 자정을 걸친 주문은 각 날짜에 확인된 금액과 수수료 증가분을 기록한다. 매수·매도 건수는 그날 체결된 고유 주문 수다.

```sql
SELECT settlement_date, account_key, currency, opening_equity, closing_equity,
       equity_change, equity_change_pct, buy_orders, sell_orders, buy_value, sell_value,
       fees, valuation_at, valuation_issue
FROM upbit.daily_settlements
ORDER BY settlement_date DESC, account_key;
```

자정 첫 1분에 확인한 평가액을 마감 평가액으로 저장한다. `equity_change`와 `equity_change_pct`는 시작·마감 평가액의 차이와 증감률이다. 과거 결산과 서비스 중단 중 빠진 날짜는 보관된 장부로 복구한다. 자정 평가 기록이나 거래 금액을 확인할 수 없으면 해당 값은 `NULL`이다. 결산은 `report_checkpoints`의 `midnight_settlement` 행에 저장하며 텔레그램 발송은 기존 보고 일정을 따른다.
