//! Поиск рынка «Up or Down» на Polymarket через Gamma API.
use serde_json::Value;
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Coin {
    Btc,
    Eth,
    Sol,
    Xrp,
    Doge,
}

impl Coin {
    pub const ALL: [Coin; 5] = [Coin::Btc, Coin::Eth, Coin::Sol, Coin::Xrp, Coin::Doge];
    pub fn slug(self) -> &'static str {
        match self {
            Coin::Btc => "btc",
            Coin::Eth => "eth",
            Coin::Sol => "sol",
            Coin::Xrp => "xrp",
            Coin::Doge => "doge",
        }
    }
    pub fn full(self) -> &'static str {
        match self {
            Coin::Btc => "Bitcoin",
            Coin::Eth => "Ethereum",
            Coin::Sol => "Solana",
            Coin::Xrp => "XRP",
            Coin::Doge => "Dogecoin",
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Coin::Btc => "BTC",
            Coin::Eth => "ETH",
            Coin::Sol => "SOL",
            Coin::Xrp => "XRP",
            Coin::Doge => "DOGE",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Window {
    M5,
    M15,
}

impl Window {
    pub fn secs(self) -> u64 {
        match self {
            Window::M5 => 300,
            Window::M15 => 900,
        }
    }
    pub fn tag(self) -> &'static str {
        match self {
            Window::M5 => "5m",
            Window::M15 => "15m",
        }
    }
}

#[derive(Clone, Debug)]
pub struct MarketInfo {
    pub slug: String,
    pub start: u64,
    pub end: u64,
    pub up_token: String,
    pub down_token: String,
    /// Идентификаторы позиций (рынки нового протокола V2); для обычных рынков их нет.
    pub up_pos: Option<String>,
    pub down_pos: Option<String>,
    /// Цена, от которой считается «выше/ниже» (если сайт уже её опубликовал).
    pub price_to_beat: Option<f64>,
}

pub fn now_unix() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

pub fn window_start(now: u64, w: Window) -> u64 {
    now - now % w.secs()
}

pub fn slug_for(coin: Coin, w: Window, start: u64) -> String {
    format!("{}-updown-{}-{}", coin.slug(), w.tag(), start)
}

/// Значение может быть массивом или строкой с JSON-массивом внутри.
fn str_list(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        Some(Value::String(s)) => serde_json::from_str::<Vec<String>>(s).unwrap_or_default(),
        _ => Vec::new(),
    }
}

pub fn parse_event(v: &Value, start: u64, w: Window, slug: &str) -> Result<MarketInfo, String> {
    let ev = match v {
        Value::Array(a) => a.first().ok_or("рынок не найден (пустой ответ)")?,
        o => o,
    };
    let m = ev.get("markets").and_then(|m| m.get(0)).ok_or("в событии нет markets")?;
    let tokens = str_list(m.get("clobTokenIds"));
    let outcomes = str_list(m.get("outcomes"));
    if tokens.len() != 2 || outcomes.len() != 2 {
        return Err(format!("неожиданный формат: tokens={}, outcomes={}", tokens.len(), outcomes.len()));
    }
    let up_idx = outcomes.iter().position(|o| o.eq_ignore_ascii_case("up")).ok_or("нет исхода Up")?;
    let positions = str_list(m.get("positionIds"));
    let (up_pos, down_pos) = if positions.len() == 2 { (Some(positions[up_idx].clone()), Some(positions[1 - up_idx].clone())) } else { (None, None) };
    let num_any = |v: Option<&Value>| match v {
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.parse::<f64>().ok(),
        _ => None,
    };
    let price_to_beat = num_any(ev.get("eventMetadata").and_then(|x| x.get("priceToBeat"))).or_else(|| num_any(m.get("eventMetadata").and_then(|x| x.get("priceToBeat"))));
    Ok(MarketInfo {
        slug: slug.to_string(),
        start,
        end: start + w.secs(),
        up_token: tokens[up_idx].clone(),
        down_token: tokens[1 - up_idx].clone(),
        up_pos,
        down_pos,
        price_to_beat,
    })
}

pub fn discover(coin: Coin, w: Window, start: u64) -> Result<MarketInfo, String> {
    let slug = slug_for(coin, w, start);
    let url = format!("https://gamma-api.polymarket.com/events?slug={slug}");
    let resp = ureq::get(&url).timeout(Duration::from_secs(6)).call().map_err(|e| format!("Gamma API: {e}"))?;
    let v: Value = resp.into_json().map_err(|e| format!("Gamma API json: {e}"))?;
    parse_event(&v, start, w, &slug)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slug_and_window() {
        assert_eq!(window_start(1_700_000_123, Window::M5), 1_700_000_100);
        assert_eq!(slug_for(Coin::Btc, Window::M5, 1_700_000_100), "btc-updown-5m-1700000100");
    }

    #[test]
    fn parses_event_with_string_arrays_and_swapped_outcomes() {
        let v: Value = serde_json::from_str(
            r#"[{"markets":[{"clobTokenIds":"[\"T_DOWN\",\"T_UP\"]","outcomes":"[\"Down\",\"Up\"]"}]}]"#,
        )
        .unwrap();
        let m = parse_event(&v, 100, Window::M5, "s").unwrap();
        assert_eq!((m.up_token.as_str(), m.down_token.as_str(), m.end), ("T_UP", "T_DOWN", 400));
        assert!(m.up_pos.is_none() && m.price_to_beat.is_none());
    }

    #[test]
    fn parses_position_ids_and_price_to_beat() {
        let v: Value = serde_json::from_str(
            r#"[{"eventMetadata":{"priceToBeat":45326.64},"markets":[{"clobTokenIds":"[\"A\",\"B\"]","positionIds":"[\"PA\",\"PB\"]","outcomes":"[\"Down\",\"Up\"]"}]}]"#,
        )
        .unwrap();
        let m = parse_event(&v, 100, Window::M5, "s").unwrap();
        assert_eq!((m.up_token.as_str(), m.up_pos.as_deref(), m.down_pos.as_deref(), m.price_to_beat), ("B", Some("PB"), Some("PA"), Some(45326.64)));
    }
}
