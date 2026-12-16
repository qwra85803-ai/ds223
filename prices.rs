//! Цены для графиков: Chainlink (по нему Polymarket считает итог) и Binance (для сравнения).
use crate::feed::{ws_session, FeedMsg};
use crate::market::Coin;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Candle {
    /// Время открытия, unix-секунды.
    pub t: u64,
    pub o: f64,
    pub h: f64,
    pub l: f64,
    pub c: f64,
}

pub fn binance_symbol(c: Coin) -> String {
    format!("{}USDT", c.name())
}

pub fn chainlink_symbol(c: Coin) -> String {
    format!("{}/usd", c.slug())
}

fn f(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

pub fn parse_kline_ws(text: &str) -> Option<Candle> {
    let v: Value = serde_json::from_str(text).ok()?;
    let k = v.get("k")?;
    Some(Candle { t: k.get("t")?.as_u64()? / 1000, o: f(k.get("o")?)?, h: f(k.get("h")?)?, l: f(k.get("l")?)?, c: f(k.get("c")?)? })
}

pub fn parse_klines_rest(v: &Value) -> Vec<Candle> {
    let mut out = Vec::new();
    if let Value::Array(a) = v {
        for k in a {
            if let (Some(t), Some(o), Some(h), Some(l), Some(c)) =
                (k.get(0).and_then(Value::as_u64), k.get(1).and_then(f), k.get(2).and_then(f), k.get(3).and_then(f), k.get(4).and_then(f))
            {
                out.push(Candle { t: t / 1000, o, h, l, c });
            }
        }
    }
    out
}

/// Возвращает пары (unix-секунды, цена) для нужного символа.
pub fn parse_chainlink(text: &str, symbol: &str) -> Vec<(f64, f64)> {
    let mut out = Vec::new();
    let Ok(v) = serde_json::from_str::<Value>(text) else { return out };
    let Some(p) = v.get("payload") else { return out };
    if let Some(s) = p.get("symbol").and_then(Value::as_str) {
        if !s.eq_ignore_ascii_case(symbol) {
            return out;
        }
    }
    if let (Some(t), Some(val)) = (p.get("timestamp").and_then(f), p.get("value").and_then(f)) {
        out.push((t / 1000.0, val));
    }
    if let Some(Value::Array(a)) = p.get("data") {
        for x in a {
            if let (Some(t), Some(val)) = (x.get("timestamp").and_then(f), x.get("value").and_then(f)) {
                out.push((t / 1000.0, val));
            }
        }
    }
    out
}

pub fn spawn_binance(coin: Coin, tx: Sender<FeedMsg>, stop: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        let sym = binance_symbol(coin);
        while !stop.load(Ordering::Relaxed) {
            let url = format!("https://api.binance.com/api/v3/klines?symbol={sym}&interval=1m&limit=40");
            match ureq::get(&url).timeout(Duration::from_secs(6)).call().map_err(|e| e.to_string()).and_then(|r| r.into_json::<Value>().map_err(|e| e.to_string())) {
                Ok(v) => parse_klines_rest(&v).into_iter().for_each(|c| {
                    let _ = tx.send(FeedMsg::Kline(c));
                }),
                Err(e) => {
                    let _ = tx.send(FeedMsg::Status(format!("Binance история: {e}")));
                }
            }
            let ws = format!("wss://stream.binance.com:9443/ws/{}@kline_1m", sym.to_lowercase());
            let r = ws_session(&ws, &[], None, &stop, None, &mut |t| {
                if let Some(c) = parse_kline_ws(t) {
                    return tx.send(FeedMsg::Kline(c)).is_ok();
                }
                true
            });
            if let Err(e) = r {
                let _ = tx.send(FeedMsg::Status(format!("Binance: {e}")));
                std::thread::sleep(Duration::from_secs(2));
            }
        }
    });
}

pub fn spawn_chainlink(coin: Coin, tx: Sender<FeedMsg>, stop: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        let sym = chainlink_symbol(coin);
        let mut variant = 0u32;
        while !stop.load(Ordering::Relaxed) {
            // Формат 0 — как в официальном SDK (фильтр строкой). Формат 1 — без фильтра, отбираем сами.
            let sub = if variant % 2 == 0 {
                format!(r#"{{"action":"subscribe","subscriptions":[{{"topic":"crypto_prices_chainlink","type":"*","filters":"{{\"symbol\":\"{sym}\"}}"}}]}}"#)
            } else {
                r#"{"action":"subscribe","subscriptions":[{"topic":"crypto_prices_chainlink","type":"*"}]}"#.to_string()
            };
            let started = std::time::Instant::now();
            let mut last_report = std::time::Instant::now();
            let (mut frames, mut ticks) = (0u32, 0u32);
            let mut sample = String::new();
            let mut gave_up = false;
            let _ = tx.send(FeedMsg::ChainStatus(format!("Chainlink: подключаюсь (формат {})…", variant % 2)));
            let r = ws_session("wss://ws-live-data.polymarket.com", &[sub], Some((&|| "PING".to_string(), Duration::from_secs(5))), &stop, None, &mut |t| {
                frames += 1;
                if sample.is_empty() && t != "PONG" {
                    sample = t.chars().take(140).collect();
                }
                for (ts, price) in parse_chainlink(t, &sym) {
                    ticks += 1;
                    if tx.send(FeedMsg::Chainlink { t: ts, price }).is_err() {
                        return false;
                    }
                }
                if ticks > 0 {
                    if last_report.elapsed() >= Duration::from_secs(20) {
                        last_report = std::time::Instant::now();
                        let _ = tx.send(FeedMsg::ChainStatus(format!("Chainlink: работает, цен {ticks}")));
                    }
                } else if started.elapsed() >= Duration::from_secs(10) {
                    gave_up = true;
                    return false;
                } else if last_report.elapsed() >= Duration::from_secs(4) {
                    last_report = std::time::Instant::now();
                    let _ = tx.send(FeedMsg::ChainStatus(format!("Chainlink: кадров {frames}, цен 0. Пример: {sample}")));
                }
                true
            });
            if gave_up {
                let _ = tx.send(FeedMsg::ChainStatus(format!("Chainlink: за 10 с нет цен (кадров {frames}). Пример: {sample}. Пробую другой формат…")));
                variant += 1;
            } else if let Err(e) = r {
                let _ = tx.send(FeedMsg::ChainStatus(format!("Chainlink: {e}; переподключение…")));
                std::thread::sleep(Duration::from_secs(2));
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_binance_ws_kline() {
        let m = r#"{"e":"kline","s":"BTCUSDT","k":{"t":1700000040000,"i":"1m","o":"100.5","c":"101.0","h":"102","l":"99.9","v":"1"}}"#;
        assert_eq!(parse_kline_ws(m), Some(Candle { t: 1_700_000_040, o: 100.5, h: 102.0, l: 99.9, c: 101.0 }));
    }

    #[test]
    fn parses_binance_rest() {
        let v: Value = serde_json::from_str(r#"[[1700000040000,"1","3","0.5","2","10",1,"0",1,"0","0","0"]]"#).unwrap();
        assert_eq!(parse_klines_rest(&v), vec![Candle { t: 1_700_000_040, o: 1.0, h: 3.0, l: 0.5, c: 2.0 }]);
    }

    #[test]
    fn parses_chainlink_single_and_history() {
        let one = r#"{"topic":"crypto_prices_chainlink","type":"update","payload":{"symbol":"btc/usd","timestamp":1700000000500,"value":45371.44}}"#;
        assert_eq!(parse_chainlink(one, "btc/usd"), vec![(1_700_000_000.5, 45371.44)]);
        assert!(parse_chainlink(one, "eth/usd").is_empty());
        let hist = r#"{"payload":{"symbol":"btc/usd","data":[{"timestamp":1000,"value":1.0},{"timestamp":2000,"value":2.0}]}}"#;
        assert_eq!(parse_chainlink(hist, "BTC/USD").len(), 2);
    }
}
