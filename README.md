# upbit

업비트 메인포켓의 원화 현물용 Rust 거래 서비스다. Telegram에서 종목명이나 코드를 받아 실계좌당 한 종목을 운용하며, 주문과 체결 상태를 PostgreSQL에 보관한다.

**기본 매매 설정은 실매수·실매도 허용, 손절 1%, 익절 1%다.** 계좌에 보유분이 있으면 Telegram 메시지 없이도 시장가 매도가 발생할 수 있다. 조회만 확인하려면 기동 전에 [config.yaml](config.yaml)의 `trading.buy_enabled`와 `trading.sell_enabled`를 모두 `false`로 설정한다.

[Telegram 메시지 발송 조건과 예시](docs/telegram-messages.md)에서 🔄 종목 교체, 🚨 긴급 매도, 📉 손절·📈 익절 알림과 `전일평가액 : 확인불가` 등 계좌 보고의 표시 형식을 확인할 수 있다.

## 계좌 없이 실행 확인

Rust 2024와 Cargo를 사용하는 Unix 환경에서 실행한다.

```sh
cargo run --locked -- --help
cargo run --locked --features fixture-broker -- replay-quotes --symbol TEST --input docs/fixtures/market-quotes.jsonl
```

예제 호가 네 건의 `valid` 값은 순서대로 `true, false, false, true`다. 이 명령에는 DB와 계좌 자격 정보가 필요 없다.

## 실계좌 연결

1. `.env.example`을 `.env`로 복사하고 파일 권한을 `chmod 600 .env`로 제한한다. `UPBIT_PROD_CREDENTIALS`에는 업비트 API 키 JSON, `UPBIT_DATABASE_URL`에는 PostgreSQL 접속 주소를 넣는다. 실행 스크립트가 이 파일을 읽는다.
2. [config.yaml](config.yaml)의 `broker.account_key`에 **메인포켓의 uuid**를 개행 없이 SHA-256으로 해시한 소문자 16진수를 입력한다. 식별자의 앞자리 0을 보존한다.
3. PostgreSQL을 시작하고 `./scripts/init-db.sh`로 DB와 주문 테이블을 준비한다. DB와 로그인 역할을 처음 생성해야 한다면 같은 서버의 관리자 접속 주소를 `DB_ADMIN_URL`로 공급할 수 있다. 재실행하면 미적용 마이그레이션을 반영한다.
4. 운영 설정을 확인한 뒤 `./run.sh`로 기동한다. Telegram으로 명령하려면 `telegram.enabled`를 `true`로 설정하고 환경 파일에 전용 봇 토큰과 개인 채팅 ID를 입력한다.

서비스 실행 중 같은 프로젝트 디렉터리의 다른 셸에서 확인한다.

```sh
./run.sh ctl status
./run.sh ctl holdings KRW-BTC
./run.sh ctl quote KRW-BTC
```

## 주문 동작

| 입력 또는 조건 | 처리 |
| --- | --- |
| `비트코인` 또는 종목 코드 | 실계좌가 비어 있으면 주문 가능 현금 전액을 기준으로 시장가 매수 |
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
