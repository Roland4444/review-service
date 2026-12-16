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
    format!(r#"<p id="review-live" role="status" aria-live="polite" data-url="{}live{}" data-revision="{}" data-editable="{}" data-login="{}{}" data-ticket-url="{}live/ticket{}" style="font-size:13px;color:#526174">Подключаем обновления…</p><script defer src="{}assets/review-live.js"></script>"#,
        esc(&a.base),esc(&path),esc(revision),editable,esc(&a.base),esc(&path),esc(&a.base),esc(&a.base),esc(&path))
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

const WS_PROTOCOL: &str = "sbis-review.v1";
const TICKET_TTL: Duration = Duration::from_secs(30);
const MAX_TICKETS: usize = 1024;

struct Ticket {
    session_hash: String,
    review_id: Option<Uuid>,
    expires: std::time::Instant,
}
#[derive(Default)]
pub struct Tickets(HashMap<String,Ticket>);
impl Tickets {
    fn issue(&mut self,session_hash:String,review_id:Option<Uuid>,now:std::time::Instant)->R<String>{
        self.0.retain(|_,t|t.expires>now);
        if self.0.len()>=MAX_TICKETS{return Err(ErrApi(StatusCode::SERVICE_UNAVAILABLE,"live_capacity"));}
        let token=format!("{}{}",Uuid::new_v4().simple(),Uuid::new_v4().simple());
        self.0.insert(digest(token.as_bytes()),Ticket{session_hash,review_id,expires:now+TICKET_TTL});
        Ok(token)
    }
    fn take(&mut self,token:&str,review_id:Option<Uuid>,now:std::time::Instant)->Option<Ticket>{
        let t=self.0.remove(&digest(token.as_bytes()))?;
        (t.expires>now&&t.review_id==review_id).then_some(t)
    }
}
fn valid_ticket_token(s:&str)->bool{
    s.len()==64&&s.bytes().all(|b|b.is_ascii_digit()||matches!(b,b'a'..=b'f'))
}
// The browser offers two subprotocols: a fixed application protocol AND
// a single-use ticket. Only the fixed protocol is echoed in the response.
fn offered_ticket(h:&HeaderMap)->Option<String>{
    let mut fixed=false;
    let mut ticket=None;
    let all=h.get_all("sec-websocket-protocol");
    for value in all.iter(){
        for value in value.to_str().ok()?.split(',').map(str::trim){
            if value==WS_PROTOCOL{
                if fixed{return None;}
                fixed=true;
            }else if let Some(token)=value.strip_prefix("ticket."){
                if ticket.is_some()||!valid_ticket_token(token){return None;}
                ticket=Some(token.to_owned());
            }else{return None;}
        }
    }
    if fixed{ticket}else{None}
}
fn trace_id(id:Option<Uuid>)->String{id.map(|v|v.to_string()).unwrap_or_else(||"cabinet".into())}
fn reject(id:Option<Uuid>,reason:&str)->ErrApi{
    eprintln!("[REVIEW_WS_REJECT] id={} reason={}",trace_id(id),reason);
    denied()
}
async fn require_document(a:&App,id:Option<Uuid>)->R<()>{
    if let Some(id)=id{
        let exists:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM reviews WHERE id=$1)")
            .bind(id).fetch_one(&a.db).await.map_err(db_err)?;
        if !exists{return Err(missing());}
    }
    Ok(())
}
// HTTP POST from an authenticated cabinet. Cookie is used here, not on
// WebSocket Upgrade (partitioned cookies in third-party iframes may differ).
// Exact Origin + custom header prevent cross-site issuance. No URL secrets.
pub async fn issue_ticket(State(a):State<App>,Query(q):Query<LiveQuery>,h:HeaderMap)->R<Json<Value>>{
    if !valid_origin(&a.base,&h)||h.get("x-sbis-review-live").and_then(|v|v.to_str().ok())!=Some("1"){
        let _=reject(q.review_id,"ticket_origin_or_header");
        return Err(bad("live_origin_invalid"));
    }
    let session=review_cookie(&h).map_err(|_|reject(q.review_id,"ticket_cookie_missing"))?;
    session_user(&a,session).await.map_err(|e|if e.0==StatusCode::FORBIDDEN{reject(q.review_id,"ticket_session_invalid")}else{e})?;
    require_document(&a,q.review_id).await?;
    let token=a.live_tickets.lock().await.issue(digest(session.as_bytes()),q.review_id,std::time::Instant::now())?;
    review_trace("REVIEW_WS_TICKET",&trace_id(q.review_id),0);
    Ok(Json(json!({"ticket":token,"expires_in":30})))
}

// Retain the old read-only session endpoint for older open browser tabs.
pub async fn session_status(State(a):State<App>,h:HeaderMap)->R<StatusCode>{
    session_user(&a,review_cookie(&h)?).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn upgrade(
    State(a):State<App>,Query(q):Query<LiveQuery>,h:HeaderMap,ws:WebSocketUpgrade,
)->R<Response>{
    if !valid_origin(&a.base,&h){return Err(reject(q.review_id,"upgrade_origin"));}
    let token=offered_ticket(&h).ok_or_else(||reject(q.review_id,"missing_or_invalid_subprotocol"))?;
    let ticket=a.live_tickets.lock().await.take(&token,q.review_id,std::time::Instant::now())
        .ok_or_else(||reject(q.review_id,"ticket_expired_used_or_wrong_document"))?;
    session_user_hash(&a,&ticket.session_hash).await.map_err(|e|if e.0==StatusCode::FORBIDDEN{reject(q.review_id,"upgrade_session_invalid")}else{e})?;
    require_document(&a,q.review_id).await?;
    let permit=a.live_slots.clone().try_acquire_owned()
        .map_err(|_|ErrApi(StatusCode::SERVICE_UNAVAILABLE,"live_capacity"))?;
    let events=a.live_changes.subscribe();
    Ok(ws.protocols([WS_PROTOCOL]).max_message_size(1024).max_frame_size(1024)
        .on_upgrade(move|socket|async move{
            let _permit=permit;
            review_trace("REVIEW_WS_UPGRADED",&trace_id(q.review_id),0);
            stream(socket,a,ticket.session_hash,q.review_id,events).await;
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
    match tokio::time::timeout(Duration::from_secs(5),session_user_hash(a,session)).await {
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
    fn ticket_single_use_bound_and_expires(){
        let mut tickets=Tickets::default();
        let now=std::time::Instant::now();
        let id=Some(Uuid::new_v4());
        let hash=digest(b"session");
        let token=tickets.issue(hash.clone(),id,now).unwrap();
        assert!(valid_ticket_token(&token));
        assert_eq!(tickets.take(&token,id,now).unwrap().session_hash,hash);
        assert!(tickets.take(&token,id,now).is_none());
        let token=tickets.issue(hash.clone(),id,now).unwrap();
        assert!(tickets.take(&token,None,now).is_none());
        assert!(tickets.take(&token,id,now).is_none());
        let token=tickets.issue(hash,id,now).unwrap();
        assert!(tickets.take(&token,id,now+TICKET_TTL).is_none());
    }
    #[test]
    fn protocol_header_requires_fixed_protocol_and_exact_ticket(){
        let token="a".repeat(64);
        let mut h=HeaderMap::new();
        assert!(offered_ticket(&h).is_none());
        h.insert("sec-websocket-protocol",HeaderValue::from_str(&format!("{WS_PROTOCOL}, ticket.{token}")).unwrap());
        assert_eq!(offered_ticket(&h),Some(token.clone()));
        h.append("sec-websocket-protocol",HeaderValue::from_static("sbis-review.v1"));
        assert!(offered_ticket(&h).is_none());
        h.insert("sec-websocket-protocol",HeaderValue::from_static("sbis-review.v1, ticket.bad"));
        assert!(offered_ticket(&h).is_none());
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
