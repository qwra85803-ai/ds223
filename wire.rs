//! Формат сообщений между relay (Railway) и терминалом: одна строка JSON на сообщение.
use crate::book::Side;
use crate::feed::FeedMsg;
use crate::market::MarketInfo;
use crate::prices::Candle;
use crate::proto::Event;
use serde_json::{json, Value};

fn side_s(s: Side) -> &'static str {
    match s {
        Side::Buy => "B",
        Side::Sell => "S",
    }
}

fn side_p(v: Option<&Value>) -> Option<Side> {
    match v?.as_str()? {
        "B" => Some(Side::Buy),
        "S" => Some(Side::Sell),
        _ => None,
    }
}

fn levels_j(l: &[(u8, f64)]) -> Value {
    Value::Array(l.iter().map(|&(c, s)| json!([c, s])).collect())
}

fn levels_p(v: Option<&Value>) -> Vec<(u8, f64)> {
    let mut out = Vec::new();
    if let Some(Value::Array(a)) = v {
        for x in a {
            if let (Some(c), Some(s)) = (x.get(0).and_then(Value::as_u64), x.get(1).and_then(Value::as_f64)) {
                out.push((c as u8, s));
            }
        }
    }
    out
}

pub fn encode(m: &FeedMsg) -> String {
    let v = match m {
        FeedMsg::Market(i) => json!({"t":"m","slug":i.slug,"start":i.start,"end":i.end,"up":i.up_token,"down":i.down_token,"upp":i.up_pos,"downp":i.down_pos,"ptb":i.price_to_beat}),
        FeedMsg::Event(Event::Book { asset, bids, asks }) => json!({"t":"book","a":asset,"b":levels_j(bids),"s":levels_j(asks)}),
        FeedMsg::Event(Event::Level { asset, side, cents, size }) => json!({"t":"lvl","a":asset,"side":side_s(*side),"c":cents,"z":size}),
        FeedMsg::Event(Event::Trade { asset, cents, size, side }) => json!({"t":"trd","a":asset,"c":cents,"z":size,"side":side_s(*side)}),
        FeedMsg::Heartbeat | FeedMsg::Rtt(_) => json!({"t":"hb"}),
        FeedMsg::ChainStatus(x) => json!({"t":"cs","x":x}),
        FeedMsg::Status(x) => json!({"t":"st","x":x}),
        FeedMsg::Chainlink { t, price } => json!({"t":"cl","ts":t,"p":price}),
        FeedMsg::Kline(c) => json!({"t":"k","ts":c.t,"o":c.o,"h":c.h,"l":c.l,"c":c.c}),
    };
    v.to_string()
}

pub fn decode(text: &str) -> Option<FeedMsg> {
    let v: Value = serde_json::from_str(text).ok()?;
    let s = |k: &str| v.get(k).and_then(Value::as_str).map(String::from);
    let f = |k: &str| v.get(k).and_then(Value::as_f64);
    let u = |k: &str| v.get(k).and_then(Value::as_u64);
    Some(match v.get("t")?.as_str()? {
        "m" => FeedMsg::Market(MarketInfo { slug: s("slug")?, start: u("start")?, end: u("end")?, up_token: s("up")?, down_token: s("down")?, up_pos: s("upp"), down_pos: s("downp"), price_to_beat: f("ptb") }),
        "book" => FeedMsg::Event(Event::Book { asset: s("a")?, bids: levels_p(v.get("b")), asks: levels_p(v.get("s")) }),
        "lvl" => FeedMsg::Event(Event::Level { asset: s("a")?, side: side_p(v.get("side"))?, cents: u("c")? as u8, size: f("z")? }),
        "trd" => FeedMsg::Event(Event::Trade { asset: s("a")?, cents: u("c")? as u8, size: f("z")?, side: side_p(v.get("side"))? }),
        "hb" => FeedMsg::Heartbeat,
        "st" => FeedMsg::Status(s("x")?),
        "cs" => FeedMsg::ChainStatus(s("x")?),
        "cl" => FeedMsg::Chainlink { t: f("ts")?, price: f("p")? },
        "k" => FeedMsg::Kline(Candle { t: u("ts")?, o: f("o")?, h: f("h")?, l: f("l")?, c: f("c")? }),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(m: FeedMsg) {
        let a = encode(&m);
        let b = encode(&decode(&a).expect("decode"));
        assert_eq!(a, b);
    }

    #[test]
    fn all_messages_survive_the_wire() {
        roundtrip(FeedMsg::Market(MarketInfo { slug: "btc-updown-5m-1".into(), start: 1, end: 301, up_token: "U".into(), down_token: "D".into(), up_pos: Some("PU".into()), down_pos: None, price_to_beat: Some(1.5) }));
        roundtrip(FeedMsg::Event(Event::Book { asset: "U".into(), bids: vec![(47, 120.5)], asks: vec![(49, 30.0), (50, 10.0)] }));
        roundtrip(FeedMsg::Event(Event::Level { asset: "U".into(), side: Side::Sell, cents: 49, size: 0.0 }));
        roundtrip(FeedMsg::Event(Event::Trade { asset: "D".into(), cents: 46, size: 219.2, side: Side::Buy }));
        roundtrip(FeedMsg::Heartbeat);
        roundtrip(FeedMsg::Status("привет".into()));
        roundtrip(FeedMsg::ChainStatus("диагностика".into()));
        roundtrip(FeedMsg::Chainlink { t: 1_700_000_000.5, price: 45371.44 });
        roundtrip(FeedMsg::Kline(Candle { t: 1_700_000_040, o: 1.0, h: 3.0, l: 0.5, c: 2.0 }));
    }

    #[test]
    fn decoded_values_are_exact() {
        match decode(&encode(&FeedMsg::Event(Event::Trade { asset: "D".into(), cents: 46, size: 219.2, side: Side::Sell }))) {
            Some(FeedMsg::Event(Event::Trade { cents, size, side, .. })) => assert_eq!((cents, size, side), (46, 219.2, Side::Sell)),
            other => panic!("{other:?}"),
        }
        assert!(decode("garbage").is_none());
        assert!(decode(r#"{"t":"pong"}"#).is_none());
    }
}
