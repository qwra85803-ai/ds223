//! Разбор сообщений WebSocket Polymarket (канал market).
use crate::book::Side;
use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Book { asset: String, bids: Vec<(u8, f64)>, asks: Vec<(u8, f64)> },
    Level { asset: String, side: Side, cents: u8, size: f64 },
    Trade { asset: String, cents: u8, size: f64, side: Side },
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

fn cents(v: &Value) -> Option<u8> {
    let c = (num(v)? * 100.0).round();
    if (1.0..=99.0).contains(&c) { Some(c as u8) } else { None }
}

fn side(v: &Value) -> Option<Side> {
    match v.as_str()?.to_ascii_uppercase().as_str() {
        "BUY" => Some(Side::Buy),
        "SELL" => Some(Side::Sell),
        _ => None,
    }
}

fn levels(v: Option<&Value>) -> Vec<(u8, f64)> {
    let mut out = Vec::new();
    if let Some(Value::Array(a)) = v {
        for l in a {
            if let (Some(c), Some(s)) = (l.get("price").and_then(cents), l.get("size").and_then(num)) {
                out.push((c, s));
            }
        }
    }
    out
}

pub fn parse_message(text: &str) -> Vec<Event> {
    let v: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return Vec::new(), // "PONG" и прочее
    };
    let mut out = Vec::new();
    match &v {
        Value::Array(a) => a.iter().for_each(|x| parse_obj(x, &mut out)),
        o => parse_obj(o, &mut out),
    }
    out
}

fn parse_obj(o: &Value, out: &mut Vec<Event>) {
    let kind = o.get("event_type").and_then(Value::as_str).unwrap_or("");
    match kind {
        "book" => {
            if let Some(asset) = o.get("asset_id").and_then(Value::as_str) {
                let bids = levels(o.get("bids").or_else(|| o.get("buys")));
                let asks = levels(o.get("asks").or_else(|| o.get("sells")));
                out.push(Event::Book { asset: asset.to_string(), bids, asks });
            }
        }
        "price_change" => {
            // новый формат: price_changes[{asset_id, price, size, side}]
            if let Some(Value::Array(a)) = o.get("price_changes") {
                for c in a {
                    push_level(c, c.get("asset_id").and_then(Value::as_str), out);
                }
            }
            // старый формат: asset_id + changes[{price, side, size}]
            if let (Some(asset), Some(Value::Array(a))) = (o.get("asset_id").and_then(Value::as_str), o.get("changes")) {
                for c in a {
                    push_level(c, Some(asset), out);
                }
            }
        }
        "last_trade_price" => {
            if let (Some(asset), Some(c), Some(s), Some(sd)) = (
                o.get("asset_id").and_then(Value::as_str),
                o.get("price").and_then(cents),
                o.get("size").and_then(num),
                o.get("side").and_then(side),
            ) {
                out.push(Event::Trade { asset: asset.to_string(), cents: c, size: s, side: sd });
            }
        }
        _ => {}
    }
}

fn push_level(c: &Value, asset: Option<&str>, out: &mut Vec<Event>) {
    if let (Some(asset), Some(p), Some(s), Some(sd)) =
        (asset, c.get("price").and_then(cents), c.get("size").and_then(num), c.get("side").and_then(side))
    {
        out.push(Event::Level { asset: asset.to_string(), side: sd, cents: p, size: s });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_book_snapshot() {
        let m = r#"[{"event_type":"book","asset_id":"AAA","market":"0x1","bids":[{"price":"0.47","size":"120.5"}],"asks":[{"price":"0.49","size":"30"},{"price":"0.5","size":"10"}]}]"#;
        let e = parse_message(m);
        assert_eq!(e, vec![Event::Book { asset: "AAA".into(), bids: vec![(47, 120.5)], asks: vec![(49, 30.0), (50, 10.0)] }]);
    }

    #[test]
    fn parses_price_change_new_format() {
        let m = r#"{"event_type":"price_change","market":"0x1","price_changes":[{"asset_id":"AAA","price":"0.48","size":"200","side":"BUY","best_bid":"0.48","best_ask":"0.49"}]}"#;
        assert_eq!(parse_message(m), vec![Event::Level { asset: "AAA".into(), side: Side::Buy, cents: 48, size: 200.0 }]);
    }

    #[test]
    fn parses_price_change_old_format() {
        let m = r#"{"event_type":"price_change","asset_id":"AAA","changes":[{"price":"0.49","side":"SELL","size":"0"}]}"#;
        assert_eq!(parse_message(m), vec![Event::Level { asset: "AAA".into(), side: Side::Sell, cents: 49, size: 0.0 }]);
    }

    #[test]
    fn parses_trade() {
        let m = r#"{"event_type":"last_trade_price","asset_id":"AAA","price":"0.456","size":"219.2","side":"BUY"}"#;
        assert_eq!(parse_message(m), vec![Event::Trade { asset: "AAA".into(), cents: 46, size: 219.2, side: Side::Buy }]);
    }

    #[test]
    fn ignores_pong_and_garbage() {
        assert!(parse_message("PONG").is_empty());
        assert!(parse_message("{}").is_empty());
    }
}
