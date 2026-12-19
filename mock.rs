//! Демо-режим: правдоподобный симулятор стакана UP/DOWN без сети.
use crate::book::{Side, N};
use crate::feed::FeedMsg;
use crate::market::{self, Coin, MarketInfo, Window};
use crate::prices::Candle;
use crate::proto::Event;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::Duration;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }
}

pub const UP: &str = "1001";
pub const DOWN: &str = "1002";

pub fn demo_market(w: Window) -> MarketInfo {
    let start = market::window_start(market::now_unix(), w);
    MarketInfo { slug: "demo".into(), start, end: start + w.secs(), up_token: UP.into(), down_token: DOWN.into(), up_pos: Some("2001".into()), down_pos: Some("2002".into()), price_to_beat: None }
}

fn base_price(c: Coin) -> f64 {
    match c {
        Coin::Btc => 45_300.0,
        Coin::Eth => 2_450.0,
        Coin::Sol => 105.0,
        Coin::Xrp => 0.62,
        Coin::Doge => 0.085,
    }
}

fn now_f64() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

pub fn spawn_demo(coin: Coin, w: Window, tx: Sender<FeedMsg>, stop: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ market::now_unix());
        // --- цены: случайное блуждание, история на 15 минут ---
        let base = base_price(coin);
        let step = base * 0.00006;
        let mut px = base;
        let rnd = |r: &mut Rng| (r.range(0, 2000) as f64 - 1000.0) / 1000.0;
        let t_now = now_f64();
        let mut t = t_now - 900.0;
        let mut candles: Vec<Candle> = Vec::new();
        while t < t_now {
            px += rnd(&mut rng) * step * 3.0;
            let _ = tx.send(FeedMsg::Chainlink { t, price: px });
            let mt = (t as u64) / 60 * 60;
            match candles.last_mut() {
                Some(c) if c.t == mt => {
                    c.h = c.h.max(px);
                    c.l = c.l.min(px);
                    c.c = px;
                }
                _ => candles.push(Candle { t: mt, o: px, h: px, l: px, c: px }),
            }
            t += 3.0;
        }
        for c in &candles {
            let _ = tx.send(FeedMsg::Kline(*c));
        }
        let mut tick = 0u32;
        let mut mid: i32 = 52; // справедливая цена UP, ¢
        let mut up_bids = [0.0f64; N];
        let mut up_asks = [0.0f64; N];
        let size = |r: &mut Rng| (r.range(2, 120) * 10) as f64 + if r.range(0, 19) == 0 { 4000.0 } else { 0.0 };
        for d in 1..=12 {
            up_bids[(mid - d + 1) as usize] = size(&mut rng);
            up_asks[(mid + d) as usize] = size(&mut rng);
        }
        let book_events = |bids: &[f64; N], asks: &[f64; N]| {
            let l = |a: &[f64; N]| (1..=99usize).filter(|&c| a[c] > 0.0).map(|c| (c as u8, a[c])).collect::<Vec<_>>();
            let mirror = |a: &[f64; N]| (1..=99usize).filter(|&c| a[100 - c] > 0.0).map(|c| (c as u8, a[100 - c])).collect::<Vec<_>>();
            [
                Event::Book { asset: UP.into(), bids: l(bids), asks: l(asks) },
                Event::Book { asset: DOWN.into(), bids: mirror(asks), asks: mirror(bids) },
            ]
        };
        let _ = tx.send(FeedMsg::Market(demo_market(w)));
        let _ = tx.send(FeedMsg::Status("ДЕМО: данные симулируются, к Polymarket нет подключения".into()));
        for e in book_events(&up_bids, &up_asks) {
            let _ = tx.send(FeedMsg::Event(e));
        }
        let emit = |tx: &Sender<FeedMsg>, c: usize, bid: Option<f64>, ask: Option<f64>| {
            // UP-уровень c и зеркальный DOWN-уровень 100-c
            if let Some(s) = bid {
                let _ = tx.send(FeedMsg::Event(Event::Level { asset: UP.into(), side: Side::Buy, cents: c as u8, size: s }));
                let _ = tx.send(FeedMsg::Event(Event::Level { asset: DOWN.into(), side: Side::Sell, cents: (100 - c) as u8, size: s }));
            }
            if let Some(s) = ask {
                let _ = tx.send(FeedMsg::Event(Event::Level { asset: UP.into(), side: Side::Sell, cents: c as u8, size: s }));
                let _ = tx.send(FeedMsg::Event(Event::Level { asset: DOWN.into(), side: Side::Buy, cents: (100 - c) as u8, size: s }));
            }
        };
        let mut cur_end = demo_market(w).end;
        while !stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(25));
            if market::now_unix() >= cur_end {
                let m = demo_market(w);
                cur_end = m.end;
                let _ = tx.send(FeedMsg::Market(m));
                for e in book_events(&up_bids, &up_asks) {
                    let _ = tx.send(FeedMsg::Event(e));
                }
            }
            let _ = tx.send(FeedMsg::Heartbeat);
            tick += 1;
            if tick % 10 == 0 {
                px += rnd(&mut rng) * step;
                let now = now_f64();
                let _ = tx.send(FeedMsg::Chainlink { t: now, price: px });
                let b = px + rnd(&mut rng) * step * 0.4;
                let mt = (now as u64) / 60 * 60;
                match candles.last_mut() {
                    Some(c) if c.t == mt => {
                        c.h = c.h.max(b);
                        c.l = c.l.min(b);
                        c.c = b;
                    }
                    _ => candles.push(Candle { t: mt, o: b, h: b, l: b, c: b }),
                }
                let _ = tx.send(FeedMsg::Kline(*candles.last().unwrap()));
            }
            match rng.range(0, 9) {
                0..=4 => {
                    // изменить объём случайного уровня рядом с ценой
                    let d = rng.range(1, 12) as i32;
                    if rng.range(0, 1) == 0 {
                        let c = (mid - d + 1) as usize;
                        up_bids[c] = size(&mut rng);
                        emit(&tx, c, Some(up_bids[c]), None);
                    } else {
                        let c = (mid + d) as usize;
                        up_asks[c] = size(&mut rng);
                        emit(&tx, c, None, Some(up_asks[c]));
                    }
                }
                5..=6 => {
                    // сделка по лучшей цене: съедает часть уровня
                    let buy = rng.range(0, 1) == 0;
                    let c = if buy { (mid + 1) as usize } else { mid as usize };
                    let take = (rng.range(1, 30) * 10) as f64;
                    let _ = tx.send(FeedMsg::Event(Event::Trade { asset: UP.into(), cents: c as u8, size: take, side: if buy { Side::Buy } else { Side::Sell } }));
                    let _ = tx.send(FeedMsg::Event(Event::Trade { asset: DOWN.into(), cents: (100 - c) as u8, size: take, side: if buy { Side::Sell } else { Side::Buy } }));
                    if buy {
                        up_asks[c] = (up_asks[c] - take).max(0.0);
                        emit(&tx, c, None, Some(up_asks[c]));
                    } else {
                        up_bids[c] = (up_bids[c] - take).max(0.0);
                        emit(&tx, c, Some(up_bids[c]), None);
                    }
                }
                7 => {
                    // цена сдвинулась на 1¢
                    let up = rng.range(0, 1) == 0;
                    if up && mid < 85 {
                        let c = (mid + 1) as usize;
                        up_asks[c] = 0.0;
                        up_bids[c] = size(&mut rng);
                        up_asks[(mid + 13) as usize] = size(&mut rng);
                        up_bids[(mid - 11) as usize] = 0.0;
                        emit(&tx, c, Some(up_bids[c]), Some(0.0));
                        emit(&tx, (mid + 13) as usize, None, Some(up_asks[(mid + 13) as usize]));
                        emit(&tx, (mid - 11) as usize, Some(0.0), None);
                        mid += 1;
                    } else if !up && mid > 15 {
                        let c = mid as usize;
                        up_bids[c] = 0.0;
                        up_asks[c] = size(&mut rng);
                        up_bids[(mid - 12) as usize] = size(&mut rng);
                        up_asks[(mid + 12) as usize] = 0.0;
                        emit(&tx, c, Some(0.0), Some(up_asks[c]));
                        emit(&tx, (mid - 12) as usize, Some(up_bids[(mid - 12) as usize]), None);
                        emit(&tx, (mid + 12) as usize, None, Some(0.0));
                        mid -= 1;
                    }
                }
                _ => {}
            }
        }
    });
}
