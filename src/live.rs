//! Browser-only realtime channel. Lisp/Rust continues to use AMQPS + Protobuf.
//! No business commands are accepted over the socket.
use super::*;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use tokio::sync::broadcast::error::RecvError;

pub fn changed(a: &App, id: Uuid) {
    // Call only AFTER a successful database commit. No receivers is normal.
    let _ = a.live_changes.send(id);
}

pub fn document_revision(version: i64, state: &str) -> String {
    format!("{version}:{state}")
}

pub fn list_revision(rows: &[ListRow]) -> String {
    // Same deterministic order as the rendered list. State matters even if
    // a receipt updates the state without incrementing version.
    let mut sha = Sha256::new();
    for row in rows {
        sha.update(row.id.as_bytes());
        sha.update(row.version.to_be_bytes());
        sha.update(row.state.as_bytes());
        sha.update([0]);
    }
    format!("{:x}", sha.finalize())
}

pub fn markup(a: &App, id: Option<Uuid>, revision: &str, editable: bool) -> String {
    let path = id.map(|id| format!("?review_id={id}")).unwrap_or_default();
    format!(r#"<p id="review-live" role="status" aria-live="polite" data-url="{}live{}" data-revision="{}" data-editable="{}" data-login="{}{}" data-session-url="{}live/session" style="font-size:13px;color:#526174">Подключаем обновления…</p><script defer src="{}assets/review-live.js"></script>"#,
        esc(&a.base),esc(&path),esc(revision),editable,esc(&a.base),esc(&path),esc(&a.base),esc(&a.base))
}

pub async fn script() -> Response {
    ([(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
        include_str!("../assets/review-live.js")).into_response()
}

#[derive(serde::Deserialize)]
pub struct LiveQuery { review_id: Option<Uuid> }

fn valid_origin(base: &str, h: &HeaderMap) -> bool {
    let Ok(url) = reqwest::Url::parse(base) else { return false };
    let expected = url.origin().ascii_serialization();
    let all = h.get_all(header::ORIGIN);
    let mut origins = all.iter();
    let first = origins.next().and_then(|v| v.to_str().ok());
    first == Some(expected.as_str()) && origins.next().is_none()
}

// Only used when a socket cannot establish/reconnect; no document polling.
pub async fn session_status(State(a): State<App>, h: HeaderMap) -> R<StatusCode> {
    session_user(&a,review_cookie(&h)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn upgrade(
    State(a): State<App>, Query(q): Query<LiveQuery>, h: HeaderMap, ws: WebSocketUpgrade,
) -> R<Response> {
    // Same origin iframe page, not the top-level Bitrix portal. No token in URL.
    if !valid_origin(&a.base, &h) { return Err(denied()); }
    let session = review_cookie(&h)?.to_owned();
    session_user(&a, &session).await?;
    if let Some(id) = q.review_id {
        let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM reviews WHERE id=$1)")
            .bind(id).fetch_one(&a.db).await.map_err(db_err)?;
        if !exists { return Err(missing()); }
    }
    let permit = a.live_slots.clone().try_acquire_owned()
        .map_err(|_| ErrApi(StatusCode::SERVICE_UNAVAILABLE, "live_capacity"))?;
    // Subscribe before reading the initial SQL snapshot: no lost update
    // between HTML generation, upgrade and the first WebSocket message.
    let events = a.live_changes.subscribe();
    Ok(ws.max_message_size(1024).max_frame_size(1024)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            stream(socket, a, session, q.review_id, events).await;
        }))
}

async fn revision(a: &App, id: Option<Uuid>) -> R<String> {
    if let Some(id) = id {
        let (version,state):(i64,String) = sqlx::query_as("SELECT version,state FROM reviews WHERE id=$1")
            .bind(id).fetch_optional(&a.db).await.map_err(db_err)?.ok_or_else(missing)?;
        Ok(document_revision(version,&state))
    } else {
        Ok(list_revision(&load_list(a).await?))
    }
}

async fn send(socket: &mut WebSocket, value: Value) -> bool {
    matches!(tokio::time::timeout(Duration::from_secs(5),
        socket.send(Message::Text(value.to_string().into()))).await, Ok(Ok(())))
}

async fn snapshot(socket: &mut WebSocket, a: &App, id: Option<Uuid>) -> bool {
    let Ok(Ok(value)) = tokio::time::timeout(Duration::from_secs(5),revision(a,id)).await else {
        return false;
    };
    send(socket,json!({"type":"snapshot","revision":value})).await
}

async fn authorized(socket: &mut WebSocket, a: &App, session: &str) -> bool {
    match tokio::time::timeout(Duration::from_secs(5),session_user(a,session)).await {
        Ok(Ok(_)) => true,
        Ok(Err(e)) if e.0 == StatusCode::FORBIDDEN => {
            let _ = send(socket,json!({"type":"session_expired"})).await;
            let _ = tokio::time::timeout(Duration::from_secs(5),socket.send(Message::Close(Some(
                CloseFrame {code:4001,reason:"session expired".into()}
            )))).await;
            false
        }
        _ => false, // temporary DB trouble: reconnect, do not mislabel expired session
    }
}

async fn stream(mut socket: WebSocket, a: App, session: String, id: Option<Uuid>, mut events: tokio::sync::broadcast::Receiver<Uuid>) {
    if !authorized(&mut socket,&a,&session).await || !snapshot(&mut socket,&a,id).await { return; }
    review_trace("REVIEW_WS_READY",&id.map(|v|v.to_string()).unwrap_or_else(||"cabinet".into()),0);
    // Keep proxies alive; check session expiry, but do not poll document state.
    let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now()+Duration::from_secs(15),Duration::from_secs(15));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Ping(_)))|Some(Ok(Message::Pong(_))) => {},
                    // Browser gets status only; all mutations still use versioned POST.
                    _ => break,
                }
            }
            change = events.recv() => {
                match change {
                    Ok(changed_id) if id.is_none() || id == Some(changed_id) => {},
                    Ok(_) => continue,
                    Err(RecvError::Lagged(_)) => {}, // refresh authoritative current state
                    Err(RecvError::Closed) => break,
                }
                let started=std::time::Instant::now();
                if !authorized(&mut socket,&a,&session).await || !snapshot(&mut socket,&a,id).await { break; }
                review_trace("REVIEW_WS_PUSH",&id.map(|v|v.to_string()).unwrap_or_else(||"cabinet".into()),started.elapsed().as_millis());
            }
            _ = heartbeat.tick() => {
                if !authorized(&mut socket,&a,&session).await ||
                    !send(&mut socket,json!({"type":"heartbeat"})).await { break; }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_origin_required() {
        let base="https://review.example/sbis-review/";
        let mut h=HeaderMap::new();
        assert!(!valid_origin(base,&h));
        for origin in ["null","https://relits.bitrix24.ru","http://review.example","https://review.example.evil","https://review.example/sbis-review/"] {
            h.insert(header::ORIGIN,HeaderValue::from_str(origin).unwrap());
            assert!(!valid_origin(base,&h));
        }
        h.insert(header::ORIGIN,HeaderValue::from_static("https://review.example"));
        assert!(valid_origin(base,&h));
        h.append(header::ORIGIN,HeaderValue::from_static("https://evil.example"));
        assert!(!valid_origin(base,&h));
    }
    #[test]
    fn revision_includes_state_and_version() {
        assert_ne!(document_revision(2,"SUBMITTED"),document_revision(2,"ACKNOWLEDGED"));
        assert_ne!(document_revision(1,"OPEN"),document_revision(3,"OPEN"));
        let mut row=ListRow{id:Uuid::nil(),job_id:"job".into(),reason:"reason".into(),state:"OPEN".into(),filename:"a.pdf".into(),title_suffix:"".into(),version:1,resolved_item_id:None};
        let first=list_revision(std::slice::from_ref(&row));
        assert_eq!(first,list_revision(std::slice::from_ref(&row)));
        row.version=2;
        assert_ne!(first,list_revision(std::slice::from_ref(&row)));
        let second=list_revision(std::slice::from_ref(&row));
        row.state="ACKNOWLEDGED".into();
        assert_ne!(second,list_revision(std::slice::from_ref(&row)));
        assert_ne!(list_revision(&[]),list_revision(&[row]));
    }
}
