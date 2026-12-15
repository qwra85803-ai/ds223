#![allow(dead_code)]
mod book;
mod feed;
mod market;
mod mock;
mod prices;
mod proto;
mod wire;
use crate::feed::FeedMsg;
use crate::market::{Coin, Window};
use serde_json::Value;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tungstenite::{accept, Error as WsError, Message};

const MAX_CLIENTS: usize = 3;
static CLIENTS: AtomicUsize = AtomicUsize::new(0);

fn main() {
    let token = std::env::var("RELAY_TOKEN").unwrap_or_default();
    if token.len() < 8 {
        eprintln!("RELAY_TOKEN не задан или слишком короткий (нужно минимум 8 символов). Задай его в Variables на Railway.");
        std::process::exit(1);
    }
    let demo = std::env::var("RELAY_DEMO").map_or(false, |v| v == "1");
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".into());
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).expect("не удалось занять порт");
    println!("PM relay запущен на порту {port}{}", if demo { " (ДЕМО-данные)" } else { "" });
    for stream in listener.incoming().flatten() {
        let token = token.clone();
        std::thread::spawn(move || {
            if CLIENTS.fetch_add(1, Ordering::SeqCst) >= MAX_CLIENTS {
                CLIENTS.fetch_sub(1, Ordering::SeqCst);
                return;
            }
            handle(stream, &token, demo);
            CLIENTS.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn coin_of(s: &str) -> Option<Coin> {
    Coin::ALL.into_iter().find(|c| c.slug() == s)
}

fn handle(stream: TcpStream, token: &str, demo: bool) {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    // Обычный браузерный запрос (не WebSocket): отвечаем «ok», чтобы можно было проверить, что сервер жив.
    let mut buf = [0u8; 2048];
    let n = stream.peek(&mut buf).unwrap_or(0);
    let head = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
    if !head.contains("upgrade: websocket") {
        let body = "PM relay ok";
        let _ = (&stream).write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).as_bytes());
        return;
    }
    let Ok(mut ws) = accept(stream) else { return };
    let _ = ws.get_ref().set_read_timeout(Some(Duration::from_secs(5)));

    // Первое сообщение клиента: токен, монета, окно.
    let cfg: Value = loop {
        match ws.read() {
            Ok(Message::Text(t)) => match serde_json::from_str(&t) {
                Ok(v) => break v,
                Err(_) => return,
            },
            Ok(_) => continue,
            Err(_) => return,
        }
    };
    let ok_token = cfg.get("token").and_then(Value::as_str).map_or(false, |t| same(t, token));
    if !ok_token {
        let _ = ws.send(Message::Text(wire::encode(&FeedMsg::Status("relay: неверный токен".into()))));
        let _ = ws.close(None);
        return;
    }
    let coin = cfg.get("coin").and_then(Value::as_str).and_then(coin_of).unwrap_or(Coin::Btc);
    let window = if cfg.get("window").and_then(Value::as_str) == Some("15m") { Window::M15 } else { Window::M5 };

    let (tx, rx) = channel::<FeedMsg>();
    let stop = Arc::new(AtomicBool::new(false));
    if demo {
        mock::spawn_demo(coin, window, tx.clone(), stop.clone());
    } else {
        feed::spawn_live(coin, window, tx.clone(), stop.clone());
        prices::spawn_chainlink(coin, tx.clone(), stop.clone());
        prices::spawn_binance(coin, tx.clone(), stop.clone());
    }
    let _ = tx.send(FeedMsg::Status(format!("relay: данные {} {}", coin.name(), window.tag())));
    drop(tx);

    let _ = ws.get_ref().set_read_timeout(Some(Duration::from_millis(1)));
    let mut last_hb = Instant::now();
    'outer: loop {
        let mut wrote = false;
        match rx.recv_timeout(Duration::from_millis(2)) {
            Ok(m) => {
                if ws.write(Message::Text(wire::encode(&m))).is_err() {
                    break;
                }
                wrote = true;
                while let Ok(m) = rx.try_recv() {
                    if ws.write(Message::Text(wire::encode(&m))).is_err() {
                        break 'outer;
                    }
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        if last_hb.elapsed() >= Duration::from_secs(1) {
            last_hb = Instant::now();
            if ws.write(Message::Text(r#"{"t":"hb"}"#.into())).is_err() {
                break;
            }
            wrote = true;
        }
        match ws.read() {
            Ok(Message::Text(t)) if t.starts_with("PING") => {
                if ws.write(Message::Text(r#"{"t":"pong"}"#.into())).is_err() {
                    break;
                }
                wrote = true;
            }
            Ok(Message::Close(_)) => break,
            Ok(_) => {}
            Err(WsError::Io(e)) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
            Err(_) => break,
        }
        if wrote && ws.flush().is_err() {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
}
