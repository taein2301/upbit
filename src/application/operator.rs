pub use crate::adapters::telegram::{OperatorStore, load_buy_stop};
use chrono::{DateTime, TimeDelta, Utc};

pub const HELP_TEXT: &str = "📖 명령 안내
/status : 상태 조회
/help : 명령 안내
/stop : 신규 매수 중단
/start : 신규 매수 재개 (설정의 매수 OFF 우선)
/reconcile : 주문 복구·계좌 대조
/reload : 매매 스위치·손절률·익절률·알림 모드 갱신
X : 보유분 전량 긴급 시장가 매도
x 종목명 또는 x 코드 : 해당 보유 종목 긴급 시장가 매도
종목명 또는 코드 : 시장가 매수 또는 종목 교체
키움·토스 종목 입력 예시 : 엘지씨엔에스
업비트 원화 마켓 예시 : ETH, ETH/KRW, KRW-ETH, 이더리움, 이더리얼
업비트 긴급 매도 예시 : x ETH/KRW";

pub(super) enum OperatorReply {
    Message(String),
    OrderAccepted(String),
}

impl OperatorReply {
    pub(super) fn text(&self) -> &str {
        match self {
            Self::Message(text) | Self::OrderAccepted(text) => text,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum OperatorCommand {
    Help,
    Status,
    SetBuyStop(bool),
    Reconcile,
    Reload,
    Liquidate,
    EmergencySell(String),
    ManualBuy {
        symbol: String,
        sent_at: DateTime<Utc>,
    },
    Notice(String),
}

pub struct OperatorRequest {
    pub client_order_id: String,
    pub command: OperatorCommand,
}

impl OperatorCommand {
    pub(crate) fn read_only(&self) -> bool {
        matches!(self, Self::Help | Self::Status)
    }

    pub(crate) fn audit_fields(&self) -> (&'static str, Option<&str>) {
        match self {
            Self::Help => ("help", None),
            Self::Status => ("status", None),
            Self::SetBuyStop(true) => ("stop", None),
            Self::SetBuyStop(false) => ("start", None),
            Self::Reconcile => ("reconcile", None),
            Self::Reload => ("reload", None),
            Self::Liquidate => ("liquidate", None),
            Self::EmergencySell(symbol) => ("emergency_sell", Some(symbol)),
            Self::ManualBuy { symbol, .. } => ("manual_buy", Some(symbol)),
            Self::Notice(reason) => ("notice", Some(reason)),
        }
    }
}

pub(crate) fn parse(
    text: &str,
    bot_username: &str,
    manual_buy: bool,
    sent_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<OperatorCommand> {
    use OperatorCommand::*;
    let text = text.trim();
    if text.is_empty() || text.chars().any(char::is_control) {
        return None;
    }
    let (first, argument) = text.split_once(char::is_whitespace).unwrap_or((text, ""));
    let argument = argument.trim();
    if first.starts_with('/') {
        let (command, target) = first.split_once('@').unwrap_or((first, bot_username));
        if !target.eq_ignore_ascii_case(bot_username) {
            return None;
        }
        let command = match (command, argument) {
            ("/help", "") => Help,
            ("/status", "") => Status,
            ("/stop", "") => SetBuyStop(true),
            ("/start", "") => SetBuyStop(false),
            ("/reload", "") => Reload,
            ("/reconcile", "") => Reconcile,
            ("/start" | "/stop", _) => {
                Notice("세션별 제어를 제공하는 전략이 연결되지 않았습니다.".into())
            }
            _ => Notice("지원하지 않는 명령입니다. /help 로 명령을 확인하세요.".into()),
        };
        return Some(command);
    }
    if first.eq_ignore_ascii_case("x") && argument.is_empty() {
        return Some(if crate::domain::recent(sent_at, now) {
            Liquidate
        } else {
            Notice("긴급 매도 메시지의 유효 시간은 발신 후 60초 미만입니다.".into())
        });
    }
    if first.eq_ignore_ascii_case("x") {
        return Some(EmergencySell(argument.to_owned()));
    }
    // Preserve numeric stock codes. Legacy returns can include a sign,
    // decimal, percentage mark, or a separate symbol after a numeric value.
    if first == "수익률"
        || (first.trim_end_matches('%').parse::<f64>().is_ok()
            && (first.contains(['%', '+', '-', '.']) || !argument.is_empty()))
    {
        return Some(Notice(
            "수익률 기준을 변경할 매도 전략이 연결되지 않았습니다.".into(),
        ));
    }
    if !manual_buy {
        return None;
    }
    let age = now.signed_duration_since(sent_at);
    Some(
        if age < TimeDelta::zero() || age >= TimeDelta::seconds(60) {
            Notice("직접 매수 메시지의 유효 시간은 발신 후 60초 미만입니다.".into())
        } else {
            ManualBuy {
                symbol: text.to_owned(),
                sent_at,
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_buy_retains_message_time_and_rejects_expired_and_future_messages() {
        let now = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let fresh = now - TimeDelta::seconds(59);
        assert_eq!(
            parse("005930", "ExampleBot", true, fresh, now),
            Some(OperatorCommand::ManualBuy {
                symbol: "005930".to_owned(),
                sent_at: fresh
            })
        );
        for sent in [now - TimeDelta::seconds(60), now + TimeDelta::seconds(1)] {
            assert!(matches!(
                parse("005930", "ExampleBot", true, sent, now),
                Some(OperatorCommand::Notice(_))
            ));
        }
        assert_eq!(parse("005930", "ExampleBot", false, now, now), None);
        assert_eq!(
            parse("이더리얼", "ExampleBot", true, fresh, now),
            Some(OperatorCommand::ManualBuy {
                symbol: "이더리얼".into(),
                sent_at: fresh
            })
        );
        assert_eq!(
            parse("x 엘지씨엔에스", "ExampleBot", true, now, now),
            Some(OperatorCommand::EmergencySell("엘지씨엔에스".into()))
        );
        assert_eq!(
            parse("X", "ExampleBot", true, now, now),
            Some(OperatorCommand::Liquidate)
        );
        assert!(matches!(
            parse("X", "ExampleBot", true, now - TimeDelta::seconds(60), now),
            Some(OperatorCommand::Notice(_))
        ));
        for text in ["12% ABC", "수익률", "/stop london", "/sell ABC"] {
            assert!(matches!(
                parse(text, "ExampleBot", true, now, now),
                Some(OperatorCommand::Notice(_))
            ));
        }
        assert_eq!(parse("/start@OtherBot", "ExampleBot", true, now, now), None);
    }
}
