//! Потоки данных: живой Polymarket (WebSocket) и сообщения в GUI.
use crate::market::{self, Coin, MarketInfo, Window};
use crate::prices::Candle;
use crate::proto::{self, Event};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Error as WsError, Message};

pub const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

#[derive(Debug, Clone)]
pub enum FeedMsg {
    /// Новое окно/рынок: GUI очищает стаканы.
    Market(MarketInfo),
    Event(Event),
    /// Любой кадр от сервера (даже «PONG»): канал жив.
    Heartbeat,
    Status(String),
    /// Цена Chainlink: время (unix-секунды) и значение.
    Chainlink { t: f64, price: f64 },
    /// Свеча Binance (новая или обновление последней).
    Kline(Candle),
    /// Пинг до relay (мс): только при работе через Railway.
    Rtt(u64),
    /// Диагностика потока Chainlink (показывается на графике, если цен нет).
    ChainStatus(String),
}

fn set_timeout(ws: &mut tungstenite::WebSocket<MaybeTlsStream<TcpStream>>, d: Duration) {
    let sock: Option<&TcpStream> = match ws.get_ref() {
        MaybeTlsStream::Plain(s) => Some(s),
        MaybeTlsStream::Rustls(s) => Some(&s.sock),
        _ => None,
    };
    if let Some(s) = sock {
        let _ = s.set_read_timeout(Some(d));
        let _ = s.set_nodelay(true);
    }
}

/// Общий цикл WebSocket. Ok(()) — стоп, конец окна или закрытие GUI.
/// `on_text` возвращает false, если читать дальше не нужно (GUI закрыт).
pub fn ws_session(
    url: &str,
    subs: &[String],
    ping: Option<(&dyn Fn() -> String, Duration)>,
    stop: &AtomicBool,
    deadline_unix: Option<u64>,
    on_text: &mut dyn FnMut(&str) -> bool,
) -> Result<(), String> {
    ws_session_out(url, subs, ping, stop, deadline_unix, &mut |t, _out| on_text(t))
}

/// То же, но обработчик может поставить в очередь сообщения для отправки (например, подписку после входа).
pub fn ws_session_out(
    url: &str,
    subs: &[String],
    ping: Option<(&dyn Fn() -> String, Duration)>,
    stop: &AtomicBool,
    deadline_unix: Option<u64>,
    on_text: &mut dyn FnMut(&str, &mut Vec<String>) -> bool,
) -> Result<(), String> {
    let (mut ws, _) = tungstenite::connect(url).map_err(|e| format!("подключение: {e}"))?;
    set_timeout(&mut ws, Duration::from_millis(200));
    for s in subs {
        ws.send(Message::Text(s.clone())).map_err(|e| format!("подписка: {e}"))?;
    }
    let mut last_ping = Instant::now();
    loop {
        if stop.load(Ordering::Relaxed) || deadline_unix.map_or(false, |d| market::now_unix() >= d) {
            let _ = ws.close(None);
            return Ok(());
        }
        if let Some((mk, every)) = ping {
            if last_ping.elapsed() >= every {
                ws.send(Message::Text(mk())).map_err(|e| format!("ping: {e}"))?;
                last_ping = Instant::now();
            }
        }
        match ws.read() {
            Ok(Message::Text(t)) => {
                let mut out: Vec<String> = Vec::new();
                let keep = on_text(&t, &mut out);
                for m in out {
                    ws.send(Message::Text(m)).map_err(|e| format!("отправка: {e}"))?;
                }
                if !keep {
                    return Ok(());
                }
            }
            Ok(Message::Close(_)) => return Err("сервер закрыл соединение".into()),
            Ok(_) => {}
            Err(WsError::Io(e)) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
            Err(e) => return Err(format!("чтение: {e}")),
        }
    }
}

fn run_market_ws(info: &MarketInfo, tx: &Sender<FeedMsg>, stop: &AtomicBool) -> Result<(), String> {
    let sub = format!(r#"{{"assets_ids":["{}","{}"],"type":"market"}}"#, info.up_token, info.down_token);
    let _ = tx.send(FeedMsg::Status("подключаюсь к Polymarket…".into()));
    let mut announced = false;
    ws_session(WS_URL, &[sub], Some((&|| "PING".to_string(), Duration::from_secs(1))), stop, Some(info.end), &mut |t| {
        if !announced {
            announced = true;
            let _ = tx.send(FeedMsg::Status("подключено к Polymarket".into()));
        }
        let _ = tx.send(FeedMsg::Heartbeat);
        for e in proto::parse_message(t) {
            if tx.send(FeedMsg::Event(e)).is_err() {
                return false;
            }
        }
        true
    })
}

/// Поток: ищет рынок текущего окна, держит соединение, на смене окна берёт следующий.
pub fn spawn_live(coin: Coin, w: Window, tx: Sender<FeedMsg>, stop: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        let mut cached: Option<MarketInfo> = None;
        while !stop.load(Ordering::Relaxed) {
            let start = market::window_start(market::now_unix(), w);
            let info = match cached.take().filter(|m| m.start == start) {
                Some(i) => i,
                None => match market::discover(coin, w, start) {
                    Ok(i) => i,
                    Err(e) => {
                        let _ = tx.send(FeedMsg::Status(format!("поиск рынка: {e}")));
                        std::thread::sleep(Duration::from_secs(2));
                        continue;
                    }
                },
            };
            let _ = tx.send(FeedMsg::Market(info.clone()));
            // Цену-цель сайт публикует не сразу: доспрашиваем несколько раз.
            if info.price_to_beat.is_none() {
                let (tx2, stop2, info2) = (tx.clone(), stop.clone(), info.clone());
                std::thread::spawn(move || {
                    for _ in 0..30 {
                        std::thread::sleep(Duration::from_secs(3));
                        if stop2.load(Ordering::Relaxed) || market::now_unix() >= info2.end {
                            return;
                        }
                        if let Ok(m) = market::discover(coin, w, info2.start) {
                            if m.price_to_beat.is_some() {
                                let _ = tx2.send(FeedMsg::Market(m));
                                return;
                            }
                        }
                    }
                });
            }
            // Следующее окно ищем заранее, чтобы на смене окна не было паузы.
            let slot: Arc<Mutex<Option<MarketInfo>>> = Arc::new(Mutex::new(None));
            {
                let (slot, stop, end) = (slot.clone(), stop.clone(), info.end);
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) && market::now_unix() + 25 < end {
                        std::thread::sleep(Duration::from_millis(500));
                    }
                    for _ in 0..40 {
                        if stop.load(Ordering::Relaxed) {
                            return;
                        }
                        if let Ok(m) = market::discover(coin, w, end) {
                            *slot.lock().unwrap() = Some(m);
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(500));
                    }
                });
            }
            if let Err(e) = run_market_ws(&info, &tx, &stop) {
                let _ = tx.send(FeedMsg::Status(format!("{e}; переподключение…")));
                std::thread::sleep(Duration::from_millis(500));
            }
            cached = slot.lock().unwrap().take();
        }
    });
}
