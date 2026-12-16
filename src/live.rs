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

pub fn markup(a: &App, id: Option<Uuid>, revision: &str, editable: bool, session:&str) -> String {
    markup_for_base(&a.base,id,revision,editable,&ticket_proof(session,id))
}
fn markup_for_base(base: &str, id: Option<Uuid>, revision: &str, editable: bool, proof:&str) -> String {
    let path= id.map(|id| format!("?review_id={id}")).unwrap_or_default();
    // Named arguments avoid accidentally appending the document query to the
    // asset URL. The script is independent of the selected document.
    format!(r#"<p id="review-live" role="status" aria-live="polite" data-url="{base}live{query}" data-revision="{revision}" data-editable="{editable}" data-login="{base}{query}" data-ticket-url="{base}live/ticket{query}" data-ticket-proof="{proof}" style="font-size:13px;color:#526174">Подключаем обновления…</p><script defer src="{base}assets/review-live.js"></script>"#,
        base=esc(base),query=esc(&path),revision=esc(revision),editable=editable,proof=esc(proof))
}

pub async fn script() -> Response {
    ([(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
        include_str!("../assets/review-live.js")).into_response()
}

#[derive(serde::Deserialize)]
pub struct LiveQuery { review_id: Option<Uuid> }

// A proxy/privacy setting may suppress Origin or send null. That is not
// authorization: both operations still require a session-bound secret.
// Reject any explicitly foreign or duplicate Origin.
pub(super) fn origin_allowed(base:&str,h:&HeaderMap)->bool{
    let Ok(url)=reqwest::Url::parse(base) else{return false};
    let expected=url.origin().ascii_serialization();
    let all=h.get_all(header::ORIGIN);
    let mut origins=all.iter();
    (match origins.next(){
        None=>true,
        Some(v)=>matches!(v.to_str(),Ok("null"))||v.to_str().ok()==Some(expected.as_str()),
    })&&origins.next().is_none()
}
fn ticket_proof(session:&str,id:Option<Uuid>)->String{
    // Do not embed the raw session or the database session hash here.
    digest(format!("sbis-review-live-v2\0{session}\0{}",trace_id(id)).as_bytes())
}
fn proof_matches(session:&str,id:Option<Uuid>,proof:&str)->bool{
    let expected=ticket_proof(session,id);
    if proof.len()!=expected.len(){return false;}
    proof.bytes().zip(expected.bytes()).fold(0u8,|d,(a,b)|d|(a^b))==0
}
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
#[derive(serde::Deserialize)]
pub struct TicketProof{proof:String}
#[derive(serde::Deserialize)]
struct SocketAuth{#[serde(rename="type")] kind:String,ticket:String}
fn socket_ticket(text:&str)->Option<String>{
    let auth:SocketAuth=serde_json::from_str(text).ok()?;
    (auth.kind=="authenticate"&&valid_ticket_token(&auth.ticket)).then_some(auth.ticket)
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
// The proof is rendered only inside an authenticated, non-cacheable cabinet
// page. Both proof and HttpOnly cookie are mandatory. Never log either.
// JSON POST (no CORS) does not depend on proprietary headers or Referer.
pub async fn issue_ticket(State(a):State<App>,Query(q):Query<LiveQuery>,h:HeaderMap,Json(body):Json<TicketProof>)->R<Json<Value>>{
    if !origin_allowed(&a.base,&h){let _=reject(q.review_id,"ticket_foreign_origin");return Err(bad("live_origin_invalid"));}
    let session=review_cookie(&h).map_err(|_|reject(q.review_id,"ticket_cookie_missing"))?;
    session_user(&a,session).await.map_err(|e|if e.0==StatusCode::FORBIDDEN{reject(q.review_id,"ticket_session_invalid")}else{e})?;
    if !proof_matches(session,q.review_id,&body.proof){
        let _=reject(q.review_id,"ticket_proof_invalid");return Err(bad("live_proof_invalid"));
    }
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
    if !origin_allowed(&a.base,&h){return Err(reject(q.review_id,"upgrade_foreign_origin"));}
    // An unauthenticated socket cannot read document state or issue commands.
    // Separate, bounded handshake capacity and a short first-message timeout.
    let auth_permit=a.live_auth_slots.clone().try_acquire_owned()
        .map_err(|_|ErrApi(StatusCode::SERVICE_UNAVAILABLE,"live_capacity"))?;
    Ok(ws.max_message_size(1024).max_frame_size(1024)
        .on_upgrade(move|mut socket|async move{
            review_trace("REVIEW_WS_UPGRADED",&trace_id(q.review_id),0);
            let session=match tokio::time::timeout(Duration::from_secs(8),authenticate_socket(&mut socket,&a,q.review_id)).await{
                Ok(Ok(session))=>session,
                Ok(Err(e))=>{
                    if e.1=="session_expired"{
                        let _=send(&mut socket,json!({"type":"session_expired"})).await;
                        close_socket(&mut socket,4001,"session expired").await;
                    }else{close_socket(&mut socket,4003,"authentication failed").await;}
                    return;
                }
                Err(_)=>{let _=reject(q.review_id,"socket_auth_timeout");close_socket(&mut socket,4003,"authentication timeout").await;return;}
            };
            let permit=match a.live_slots.clone().try_acquire_owned(){
                Ok(p)=>p,
                Err(_)=>{close_socket(&mut socket,1013,"capacity").await;return;}
            };
            drop(auth_permit);
            let _permit=permit;
            let events=a.live_changes.subscribe();
            review_trace("REVIEW_WS_AUTHENTICATED",&trace_id(q.review_id),0);
            stream(socket,a,session,q.review_id,events).await;
        }))
}

async fn close_socket(socket:&mut WebSocket,code:u16,reason:&'static str){
    let _=tokio::time::timeout(Duration::from_secs(1),socket.send(Message::Close(Some(
        CloseFrame{code,reason:reason.into()}
    )))).await;
}
async fn authenticate_socket(socket:&mut WebSocket,a:&App,id:Option<Uuid>)->R<String>{
    let token=match socket.recv().await{
        Some(Ok(Message::Text(text)))=>socket_ticket(text.as_str()),
        _=>None,
    }.ok_or_else(||reject(id,"socket_auth_frame_invalid"))?;
    let ticket=a.live_tickets.lock().await.take(&token,id,std::time::Instant::now())
        .ok_or_else(||reject(id,"ticket_expired_used_or_wrong_document"))?;
    session_user_hash(a,&ticket.session_hash).await.map_err(|e|{
        if e.0==StatusCode::FORBIDDEN{
            let _=reject(id,"socket_session_expired");
            ErrApi(StatusCode::UNAUTHORIZED,"session_expired")
        }else{e}
    })?;
    require_document(a,id).await?;
    Ok(ticket.session_hash)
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
    fn markup_urls_are_correct_for_list_and_document() {
        let base="https://review.example/sbis-review/";
        let list=markup_for_base(base,None,"hash",false,"test-proof");
        assert!(list.contains(&format!("data-url=\"{base}live\"")));
        assert!(list.contains(&format!("data-ticket-url=\"{base}live/ticket\"")));
        assert!(list.contains(&format!("data-login=\"{base}\"")));
        assert!(list.contains(&format!("src=\"{base}assets/review-live.js\"")));
        let id=Uuid::nil();
        let doc=markup_for_base(base,Some(id),"2:OPEN",true,"test-proof");
        assert!(doc.contains(&format!("data-url=\"{base}live?review_id={id}\"")));
        assert!(doc.contains(&format!("data-ticket-url=\"{base}live/ticket?review_id={id}\"")));
        assert!(doc.contains(&format!("data-login=\"{base}?review_id={id}\"")));
        assert!(doc.contains(&format!("src=\"{base}assets/review-live.js\"")));
        assert!(doc.contains("data-ticket-proof=\"test-proof\""));
        assert!(!doc.contains(&format!("{id}assets/")));
    }
    #[test]
    fn foreign_origin_rejected_but_missing_origin_can_use_session_proof(){
        let base="https://review.example/sbis-review/";
        let mut h=HeaderMap::new();
        assert!(origin_allowed(base,&h));
        h.insert(header::ORIGIN,HeaderValue::from_static("null"));
        assert!(origin_allowed(base,&h));
        for origin in ["https://relits.bitrix24.ru","http://review.example","https://review.example.evil","https://review.example/sbis-review/"]{
            h.insert(header::ORIGIN,HeaderValue::from_str(origin).unwrap());
            assert!(!origin_allowed(base,&h));
        }
        h.insert(header::ORIGIN,HeaderValue::from_static("https://review.example"));
        assert!(origin_allowed(base,&h));
        h.append(header::ORIGIN,HeaderValue::from_static("https://evil.example"));
        assert!(!origin_allowed(base,&h));
        let id=Some(Uuid::new_v4());let session="a".repeat(64);
        let proof=ticket_proof(&session,id);
        assert!(proof_matches(&session,id,&proof));
        assert!(!proof_matches(&session,None,&proof));
        assert!(!proof_matches("other",id,&proof));
        assert!(!proof_matches(&session,id,""));
        assert_ne!(proof,digest(session.as_bytes()));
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
    fn only_authenticated_first_message_is_accepted(){
        let token="a".repeat(64);
        assert_eq!(socket_ticket(&json!({"type":"authenticate","ticket":token}).to_string()),Some(token.clone()));
        assert!(socket_ticket(&json!({"type":"snapshot","ticket":token}).to_string()).is_none());
        assert!(socket_ticket(r#"{"type":"authenticate","ticket":"bad"}"#).is_none());
        assert!(socket_ticket("").is_none());
    }
    #[test]
    fn revision_includes_state_and_version() {
        assert_ne!(document_revision(2,"SUBMITTED"),document_revision(2,"ACKNOWLEDGED"));
        assert_ne!(document_revision(2,"ACKNOWLEDGED"),document_revision(3,"CREATED"));
        assert_ne!(document_revision(1,"OPEN"),document_revision(3,"OPEN"));
        let mut row=ListRow{id:Uuid::nil(),job_id:"job".into(),reason:"reason".into(),state:"OPEN".into(),filename:"a.pdf".into(),title_suffix:"".into(),version:1,resolved_item_id:None,resolved_entity_type_id:None,final_error:None};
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
