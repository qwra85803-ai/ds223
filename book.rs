use std::time::{Duration, Instant};

/// Индекс = цена в центах (0..=100). Используются 1..=99.
pub const N: usize = 101;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug)]
pub struct LastTrade {
    pub price: u8,
    pub size: f64,
    pub side: Side,
    pub at: Instant,
}

#[derive(Clone, Copy, Debug)]
pub struct HealthCfg {
    /// Если дольше этого не приходило ни одного сообщения — данные стоят.
    pub stale_ms: u64,
    /// На сколько центов последняя сделка может выходить за спред.
    pub diverge_tol: u8,
    /// Сколько расхождение должно держаться, чтобы считаться поломкой.
    pub diverge_hold_ms: u64,
}

impl Default for HealthCfg {
    fn default() -> Self {
        Self { stale_ms: 3000, diverge_tol: 2, diverge_hold_ms: 500 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    NoData,
    Ok,
    /// Нет сообщений уже столько миллисекунд.
    Stale(u64),
    /// Последняя сделка далеко от лучшего бида/аска.
    Diverged { trade: u8, bid: u8, ask: u8 },
    /// Бид >= аск: стакан сломан.
    Crossed { bid: u8, ask: u8 },
}

impl Health {
    pub fn is_ok(&self) -> bool {
        matches!(self, Health::Ok)
    }
}

#[derive(Clone)]
pub struct Book {
    pub bids: [f64; N],
    pub asks: [f64; N],
    pub last_trade: Option<LastTrade>,
    pub last_msg: Instant,
    pub has_snapshot: bool,
    diverged_since: Option<Instant>,
}

impl Default for Book {
    fn default() -> Self {
        Self::new()
    }
}

impl Book {
    pub fn new() -> Self {
        Self {
            bids: [0.0; N],
            asks: [0.0; N],
            last_trade: None,
            last_msg: Instant::now(),
            has_snapshot: false,
            diverged_since: None,
        }
    }

    pub fn touch(&mut self) {
        self.last_msg = Instant::now();
    }

    pub fn apply_snapshot(&mut self, bids: &[(u8, f64)], asks: &[(u8, f64)]) {
        self.bids = [0.0; N];
        self.asks = [0.0; N];
        for &(c, s) in bids {
            self.bids[c as usize] += s;
        }
        for &(c, s) in asks {
            self.asks[c as usize] += s;
        }
        self.has_snapshot = true;
        self.touch();
    }

    /// `size` — новый ПОЛНЫЙ объём на уровне (0 = уровень снят).
    pub fn set_level(&mut self, side: Side, cents: u8, size: f64) {
        let c = cents as usize;
        if c >= N {
            return;
        }
        match side {
            Side::Buy => self.bids[c] = size.max(0.0),
            Side::Sell => self.asks[c] = size.max(0.0),
        }
        self.touch();
    }

    pub fn apply_trade(&mut self, cents: u8, size: f64, side: Side) {
        self.last_trade = Some(LastTrade { price: cents, size, side, at: Instant::now() });
        self.touch();
    }

    pub fn best_bid(&self) -> Option<u8> {
        (1..=99u8).rev().find(|&c| self.bids[c as usize] > 0.0)
    }

    pub fn best_ask(&self) -> Option<u8> {
        (1..=99u8).find(|&c| self.asks[c as usize] > 0.0)
    }

    pub fn spread(&self) -> Option<i32> {
        Some(self.best_ask()? as i32 - self.best_bid()? as i32)
    }

    pub fn size_at(&self, c: u8) -> f64 {
        let i = c as usize;
        if self.asks[i] > 0.0 { self.asks[i] } else { self.bids[i] }
    }

    pub fn health(&mut self, now: Instant, cfg: &HealthCfg) -> Health {
        if !self.has_snapshot {
            return Health::NoData;
        }
        let silent = now.saturating_duration_since(self.last_msg);
        if silent > Duration::from_millis(cfg.stale_ms) {
            return Health::Stale(silent.as_millis() as u64);
        }
        let (bid, ask) = match (self.best_bid(), self.best_ask()) {
            (Some(b), Some(a)) => (b, a),
            _ => return Health::Ok,
        };
        if bid >= ask {
            return Health::Crossed { bid, ask };
        }
        if let Some(t) = self.last_trade {
            let fresh = now.saturating_duration_since(t.at) < Duration::from_secs(5);
            let off = t.price.saturating_add(cfg.diverge_tol) < bid || t.price > ask.saturating_add(cfg.diverge_tol);
            if fresh && off {
                let since = *self.diverged_since.get_or_insert(now);
                if now.saturating_duration_since(since) >= Duration::from_millis(cfg.diverge_hold_ms) {
                    return Health::Diverged { trade: t.price, bid, ask };
                }
                return Health::Ok;
            }
        }
        self.diverged_since = None;
        Health::Ok
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Book {
        let mut b = Book::new();
        b.apply_snapshot(&[(45, 100.0), (46, 250.0), (44, 10.0)], &[(48, 300.0), (49, 80.0), (60, 5.0)]);
        b
    }

    #[test]
    fn best_prices_and_spread() {
        let b = sample();
        assert_eq!(b.best_bid(), Some(46));
        assert_eq!(b.best_ask(), Some(48));
        assert_eq!(b.spread(), Some(2));
    }

    #[test]
    fn level_updates() {
        let mut b = sample();
        b.set_level(Side::Sell, 48, 0.0);
        assert_eq!(b.best_ask(), Some(49));
        b.set_level(Side::Buy, 47, 12.0);
        assert_eq!(b.best_bid(), Some(47));
    }

    #[test]
    fn healthy_book() {
        let mut b = sample();
        assert_eq!(b.health(Instant::now(), &HealthCfg::default()), Health::Ok);
    }

    #[test]
    fn stale_detected() {
        let mut b = sample();
        let later = Instant::now() + Duration::from_secs(5);
        assert!(matches!(b.health(later, &HealthCfg::default()), Health::Stale(_)));
    }

    #[test]
    fn trade_far_from_book_is_flagged_after_hold() {
        let mut b = sample();
        b.apply_trade(56, 10.0, Side::Buy); // как в ТЗ: сделка на 56, стакан на 47-48
        let cfg = HealthCfg::default();
        let t0 = Instant::now();
        assert_eq!(b.health(t0, &cfg), Health::Ok); // ещё не держится достаточно долго
        b.last_msg = t0 + Duration::from_millis(600); // стакан не молчит, но не обновился
        let h = b.health(t0 + Duration::from_millis(600), &cfg);
        assert!(matches!(h, Health::Diverged { trade: 56, .. }), "{h:?}");
    }

    #[test]
    fn trade_near_book_is_fine() {
        let mut b = sample();
        b.apply_trade(49, 10.0, Side::Buy);
        assert_eq!(b.health(Instant::now(), &HealthCfg::default()), Health::Ok);
    }

    #[test]
    fn crossed_book_is_flagged() {
        let mut b = sample();
        b.set_level(Side::Buy, 50, 10.0);
        assert!(matches!(b.health(Instant::now(), &HealthCfg::default()), Health::Crossed { .. }));
    }
}
