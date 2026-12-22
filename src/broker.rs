//! All cross-service traffic is AMQPS. Database outbox is committed with UI changes.
use super::{wire::*, *};
use anyhow::{ensure, Context, Result};
use lapin::{options::*, types::FieldTable, BasicProperties, Connection, ConnectionProperties, Channel, publisher_confirm::Confirmation};
use prost::Message;
use tokio_amqp::*;
use futures_util::StreamExt;

const MAX_BODY: usize=8*1024*1024;

fn queue_pair_valid(requests: &str, responses: &str) -> bool {
    fn valid(q: &str) -> bool {
        !q.is_empty() && q.len() <= 200 && q.as_bytes()[0].is_ascii_alphanumeric()
            && q.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b,b'_'|b'-'|b'.'))
            && !q.starts_with("amq.") && !q.ends_with(".dead")
    }
    valid(requests) && valid(responses) && requests != responses
}
fn validate_broker_scope(url:&str)->anyhow::Result<()>{
    let url=reqwest::Url::parse(url).map_err(|_|anyhow::anyhow!("invalid AMQP URL"))?;
    ensure!(url.scheme()=="amqps"&&url.host_str().is_some(),"AMQPS URL required");
    Ok(())
}
#[derive(Clone)]
pub(crate) struct Config {
    url:String, requests:String, responses:String, pub(crate) targets:CrmTargets,
}
impl Config {
    pub(crate) fn load()->Result<Self>{
        let url=env::var("AMQP_URL")?;validate_broker_scope(&url)?;
        let requests=env::var("REVIEW_REQUEST_QUEUE")?;
        let responses=env::var("REVIEW_RESPONSE_QUEUE")?;
        ensure!(queue_pair_valid(&requests,&responses),"invalid Review queue pair");
        let targets=CrmTargets::checked(env::var("CRM_INVOICE_ENTITY_TYPE_ID")?.parse()?,env::var("CRM_CONTRACT_ENTITY_TYPE_ID")?.parse()?)?;
        Ok(Self{url,requests,responses,targets})
    }
    pub(crate) async fn bind_database(&self, db:&PgPool)->Result<()> {
        // A persistent deployment marker, not a notification setting. A production
        // process must never republish an existing test outbox.
        let mut tx=db.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(174115331)").execute(&mut *tx).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS review_deployment(singleton boolean PRIMARY KEY CHECK(singleton), scope text NOT NULL)").execute(&mut *tx).await?;
        let scope=serde_json::json!([self.targets.invoice,self.targets.contract,self.requests,self.responses]).to_string();
        let old:Option<String>=sqlx::query_scalar("SELECT scope FROM review_deployment WHERE singleton").fetch_optional(&mut *tx).await?;
        if let Some(old)=old {
            if old!=scope {
                // Older marker contained a leading boolean; migrate only an exact identity match.
                let v:serde_json::Value=serde_json::from_str(&old)?;
                let a=v.as_array().context("invalid review scope")?;
                let expected:serde_json::Value=serde_json::from_str(&scope)?;
                ensure!(a.len()==5&&a[0].is_boolean()&&a[1..]==expected.as_array().unwrap()[..],"review database belongs to another target or queue pair");
                sqlx::query("UPDATE review_deployment SET scope=$1 WHERE singleton=true").bind(&scope).execute(&mut *tx).await?;
            }
        }else{
            let has_rows:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM reviews) OR EXISTS(SELECT 1 FROM review_outbox)").fetch_one(&mut *tx).await?;
            ensure!(!has_rows||env::var("REVIEW_ADOPT_UNMARKED_DB").as_deref()==Ok("YES"),"unmarked nonempty review database; verify identity and set REVIEW_ADOPT_UNMARKED_DB=YES once");
            sqlx::query("INSERT INTO review_deployment(singleton,scope) VALUES(true,$1)").bind(scope).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        println!("[REVIEW CONFIG] targets={}/{} queues={}/{}",self.targets.invoice,self.targets.contract,self.requests,self.responses);
        Ok(())
    }
}
pub async fn enqueue(tx:&mut sqlx::Transaction<'_,sqlx::Postgres>,event:&ReviewEvent)->Result<(),sqlx::Error>{
 sqlx::query("INSERT INTO review_outbox(event_id,request_id,payload) VALUES($1,$2,$3) ON CONFLICT(event_id) DO NOTHING").bind(&event.event_id).bind(&event.request_id).bind(event.encode_to_vec()).execute(&mut **tx).await?;Ok(())
}
fn valid_request(r:&ReviewRequest)->bool{
 let name=r.filename.to_ascii_lowercase();let b=&r.original_document;
 let magic=(name.ends_with(".pdf")&&b.starts_with(b"%PDF-"))||((name.ends_with(".xlsx")||name.ends_with(".docx"))&&b.starts_with(b"PK\x03\x04"))||((name.ends_with(".xls")||name.ends_with(".doc"))&&b.starts_with(&[0xd0,0xcf,0x11,0xe0,0xa1,0xb1,0x1a,0xe1]))||(name.ends_with(".xml")&&is_contract(&r.document_type)&&!b.is_empty());
 let allowed=if r.document_type=="invoice" {name.ends_with(".pdf")||name.ends_with(".xls")||name.ends_with(".xlsx")||name.ends_with(".doc")||name.ends_with(".docx")}else{is_contract(&r.document_type)};
 allowed&&magic&&b.len()<=MAX_FILE&&valid_id(&r.job_id)&&valid_id(&r.request_id)&&r.request_id==format!("{}--review-{}",r.job_id,r.source_revision)&&r.source_revision>0&&r.source_revision<=i64::MAX as u64&&r.assigned_user_id<=i64::MAX as u64&&r.title_suffix.chars().count()<=100&&!r.title_suffix.chars().any(|c|c.is_control())&&r.filename.chars().count()<=250&&!r.reason.trim().is_empty()&&r.reason.chars().count()<=4000&&r.recognized_fields_json.len()<=128*1024&&digest(b)==r.source_sha256
}
async fn register(a:&App,r:ReviewRequest,body:&[u8])->Result<bool>{
 let started=std::time::Instant::now();
 if !valid_request(&r){return Ok(false)}
 let fields:Value=match serde_json::from_str::<Value>(&r.recognized_fields_json){Ok(v) if v.is_object()=>v,_=>return Ok(false)};
 let hash=digest(body);let mut tx=a.db.begin().await?;
 let id=Uuid::new_v4();
 let inserted=sqlx::query("INSERT INTO reviews(id,job_id,request_id,source_revision,document_type,request_sha256,assigned_user_id,reason,filename,original,original_sha256,initial_fields,title_suffix) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT DO NOTHING")
 .bind(id).bind(&r.job_id).bind(&r.request_id).bind(r.source_revision as i64).bind(&r.document_type).bind(&hash).bind(r.assigned_user_id as i64).bind(&r.reason).bind(&r.filename).bind(&r.original_document).bind(&r.source_sha256).bind(fields).bind(&r.title_suffix).execute(&mut *tx).await?.rows_affected()==1;
 let old:Option<(Uuid,String)>=sqlx::query_as("SELECT id,request_sha256 FROM reviews WHERE request_id=$1").bind(&r.request_id).fetch_optional(&mut *tx).await?;
 let Some((id,old_hash))=old else{return Ok(false)};if old_hash!=hash{return Ok(false)}
 // Preserve the registered request and recipient snapshot atomically.
 // A RabbitMQ redelivery is not a new notification event.
 if inserted {
   let ids:Vec<i64>=a.review_users.iter().copied().collect();
   notifications::enqueue_new_review(&mut tx,id,&ids).await?;
 }
 let event=ReviewEvent{request_id:r.request_id.clone(),event_id:format!("{}--registered",r.request_id),kind:"REGISTERED".into(),review_id:id.to_string(),job_id:r.job_id,source_revision:r.source_revision,source_sha256:r.source_sha256,document_type:r.document_type,editor_user_id:0,corrected_fields_json:String::new(),comment:String::new(),url:link(a,id).map_err(|_|anyhow::anyhow!("application not installed"))?,decision:String::new()};
 enqueue(&mut tx,&event).await?;tx.commit().await?;review_trace("REVIEW_REGISTER_COMMIT",&event.request_id,started.elapsed().as_millis());live::changed(a,id);Ok(true)
}
async fn receipt(a:&App,r:ReviewReceipt)->Result<bool>{
 let started=std::time::Instant::now();let Ok(id)=Uuid::parse_str(&r.review_id) else{return Ok(false)};
 let mut tx=a.db.begin().await?;
 let found=sqlx::query("UPDATE review_outbox o SET received_at=COALESCE(o.received_at,now()) FROM reviews r WHERE o.request_id=r.request_id AND o.event_id=$1 AND r.request_id=$2 AND r.id=$3 AND r.original_sha256=$4").bind(&r.event_id).bind(&r.request_id).bind(id).bind(&r.source_sha256).execute(&mut *tx).await?.rows_affected();
 if found!=1{return Ok(false)}
 if r.event_id==format!("{}--decision",r.request_id){sqlx::query("UPDATE reviews SET state='ACKNOWLEDGED',acknowledged_at=COALESCE(acknowledged_at,now()) WHERE id=$1 AND state='SUBMITTED'").bind(id).execute(&mut *tx).await?;}
 tx.commit().await?;review_trace("REVIEW_RECEIPT_COMMIT",&r.event_id,started.elapsed().as_millis());live::changed(a,id);Ok(true)
}
// Idempotent update of exactly the versioned reclassification action.
async fn reclass_result(a:&App,r:ReviewReclassifyResult,body:&[u8])->Result<bool>{
 let started=std::time::Instant::now();
 let Ok(id)=Uuid::parse_str(&r.review_id) else{return Ok(false)};
 if !valid_id(&r.request_id)||!valid_id(&r.event_id)||!crm_kind(&r.target_type)||r.recognized_fields_json.len()>128*1024||r.error.chars().count()>1000{return Ok(false)}
 let fields:Value=match serde_json::from_str::<Value>(&r.recognized_fields_json){Ok(v) if v.is_object()&&strv(&v,"document_type")==r.target_type.as_str()=>v,_=>return Ok(false)};
 let resolved_item=if r.existing_contract_item_id==0 {None} else {
   if !is_contract(&r.target_type)||r.existing_contract_item_id>i64::MAX as u64{return Ok(false)}
   Some(r.existing_contract_item_id as i64)
 };
 let hash=digest(body);
 let mut tx=a.db.begin().await?;
 let old:Option<String>=sqlx::query_scalar("SELECT payload_sha256 FROM review_reclass_results WHERE event_id=$1").bind(&r.event_id).fetch_optional(&mut *tx).await?;
 if let Some(h)=old{return Ok(h==hash)}
 let payload:Option<Vec<u8>>=sqlx::query_scalar("SELECT payload FROM review_outbox WHERE event_id=$1 AND request_id=$2").bind(&r.event_id).bind(&r.request_id).fetch_optional(&mut *tx).await?;
 let Some(payload)=payload else{return Ok(false)};
 let Ok(e)=ReviewEvent::decode(payload.as_slice()) else{return Ok(false)};
 let expected:Value=serde_json::from_str(&e.corrected_fields_json)?;
 if e.kind!="RECLASSIFY"||e.event_id!=r.event_id||e.request_id!=r.request_id||e.review_id!=r.review_id||e.source_sha256!=r.source_sha256||e.source_revision!=r.source_revision||strv(&expected,"document_type")!=r.target_type.as_str(){return Ok(false)}
 let Some(version)=expected["version"].as_i64() else{return Ok(false)};
 // Deployment-scoped DB and exact event identity, not title suffix, authorize the result.
 let n=sqlx::query("UPDATE reviews SET initial_fields=$1,reclass_error=NULLIF($2,''),state=$10,resolved_item_id=$11,resolved_entity_type_id=CASE WHEN $11::bigint IS NULL THEN NULL ELSE $12::bigint END,version=version+1 WHERE id=$3 AND request_id=$4 AND original_sha256=$5 AND source_revision=$6 AND reclass_event_id=$7 AND selected_type=$8 AND version=$9 AND state='RECLASSIFY_PENDING'")
 .bind(fields).bind(&r.error).bind(id).bind(&r.request_id).bind(&r.source_sha256).bind(r.source_revision as i64).bind(&r.event_id).bind(&r.target_type).bind(version).bind(if resolved_item.is_some(){"DUPLICATE"}else{"OPEN"}).bind(resolved_item).bind(a.targets.contract as i64).execute(&mut *tx).await?.rows_affected();
 if n!=1{return Ok(false)}
 sqlx::query("INSERT INTO review_reclass_results(event_id,request_id,payload_sha256) VALUES($1,$2,$3)").bind(&r.event_id).bind(&r.request_id).bind(hash).execute(&mut *tx).await?;
 sqlx::query("UPDATE review_outbox SET received_at=COALESCE(received_at,now()) WHERE event_id=$1").bind(&r.event_id).execute(&mut *tx).await?;
 tx.commit().await?;review_trace("REVIEW_RECLASS_RESULT_COMMIT",&r.event_id,started.elapsed().as_millis());live::changed(a,id);Ok(true)
}
async fn handle(a:&App,c:&Config,d:&lapin::message::Delivery)->Result<bool>{
 let started=std::time::Instant::now();
 if d.data.len()>MAX_BODY||d.properties.content_type().as_ref().map(|x|x.as_str())!=Some("application/x-protobuf")||d.properties.reply_to().as_ref().map(|x|x.as_str())!=Some(c.responses.as_str()){return Ok(false)}
 let id=d.properties.correlation_id().as_ref().map(|x|x.as_str()).unwrap_or("");
 review_trace("REVIEW_DELIVERY",id,started.elapsed().as_millis());
 match d.properties.kind().as_ref().map(|x|x.as_str()){
 Some("ReviewRequest")=>match ReviewRequest::decode(d.data.as_slice()){Ok(r) if r.request_id==id=>register(a,r,&d.data).await,_=>Ok(false)},
 Some("ReviewReceipt")=>match ReviewReceipt::decode(d.data.as_slice()){Ok(r) if r.request_id==id=>receipt(a,r).await,_=>Ok(false)},
 Some("ReviewFinalResult")=>match ReviewFinalResult::decode(d.data.as_slice()){Ok(r) if r.request_id==id=>final_result::commit(a,r,&d.data).await,_=>Ok(false)},
 Some("ReviewReclassifyResult")=>match ReviewReclassifyResult::decode(d.data.as_slice()){Ok(r) if r.request_id==id=>reclass_result(a,r,&d.data).await,_=>Ok(false)},_=>Ok(false)}
}
async fn send(ch:&Channel,q:&str,event:&ReviewEvent,body:&[u8])->Result<()>{
 let started=std::time::Instant::now();let p=BasicProperties::default().with_delivery_mode(2).with_content_type("application/x-protobuf".into()).with_type("ReviewEvent".into()).with_correlation_id(event.request_id.clone().into()).with_message_id(event.event_id.clone().into());
 let result=ch.basic_publish("",q,BasicPublishOptions{mandatory:true,..Default::default()},body,p).await?.await?;ensure!(matches!(result,Confirmation::Ack(None)),"publish unconfirmed or unrouted");review_trace("REVIEW_EVENT_CONFIRM",&event.event_id,started.elapsed().as_millis());Ok(())
}
async fn run(a:&App,c:&Config)->Result<()>{
 let conn=Connection::connect(&c.url,ConnectionProperties::default().with_tokio()).await.map_err(|_|anyhow::anyhow!("AMQPS connection failed"))?;
 let ch=conn.create_channel().await?;let pubch=conn.create_channel().await?;
 // Passive: never change existing topology or silently fall back to another queue.
 for q in [&c.requests,&c.responses]{ch.queue_declare(q,QueueDeclareOptions{passive:true,..Default::default()},FieldTable::default()).await?;}
 pubch.confirm_select(ConfirmSelectOptions::default()).await?;println!("[REVIEW AMQP] ready {} / {}",c.requests,c.responses);
 // Wait until valid application links exist, then use a push consumer.
 while a.app_code.get().is_none(){tokio::time::sleep(Duration::from_secs(2)).await;}
 ch.basic_qos(32,BasicQosOptions::default()).await?;
 let mut consumer=ch.basic_consume(&c.requests,"sbis-review-pool",BasicConsumeOptions::default(),FieldTable::default()).await?;
 let receive=async {
   while let Some(delivery)=consumer.next().await {
     let d=delivery?;let started=std::time::Instant::now();
     if handle(a,c,&d).await?{d.ack(BasicAckOptions::default()).await?;review_trace("REVIEW_REQUEST_ACK",d.properties.correlation_id().as_ref().map(|x|x.as_str()).unwrap_or(""),started.elapsed().as_millis());}
     else{eprintln!("[REVIEW] invalid/conflicting message sent to DLQ");d.nack(BasicNackOptions{requeue:false,..Default::default()}).await?;}
   }
   anyhow::bail!("review consumer ended")
 };
 let publish=async {
   loop {
     let rows:Vec<(String,Vec<u8>)>=sqlx::query_as("SELECT event_id,payload FROM review_outbox WHERE received_at IS NULL AND (published_at IS NULL OR published_at<now()-interval '10 minutes') ORDER BY created_at LIMIT 32").fetch_all(&a.db).await?;
     for (id,b) in rows{let e=ReviewEvent::decode(b.as_slice())?;send(&pubch,&c.responses,&e,&b).await?;sqlx::query("UPDATE review_outbox SET published_at=now() WHERE event_id=$1").bind(id).execute(&a.db).await?;}
     tokio::time::sleep(Duration::from_millis(100)).await;
   }
   #[allow(unreachable_code)]
   Ok::<(),anyhow::Error>(())
 };
 tokio::select!{r=receive=>r,r=publish=>r}
}
pub fn start(a:App,c:Config)->Result<()>{tokio::spawn(async move{loop{if run(&a,&c).await.is_err(){eprintln!("[REVIEW AMQP] disconnected or operation failed; retry in 5s")}tokio::time::sleep(Duration::from_secs(5)).await;}});Ok(())}
#[cfg(test)]mod tests{use super::*;
 #[test]fn basic_wire_request(){let b=b"%PDF-test".to_vec();let mut r=ReviewRequest{request_id:"job-1--review-1".into(),job_id:"job-1".into(),document_type:"contract".into(),assigned_user_id:0,filename:"test.pdf".into(),source_sha256:digest(&b),original_document:b,recognized_fields_json:"{}".into(),reason:"test".into(),source_revision:1,title_suffix:"[THREE-DAY-TEST]".into()};assert!(valid_request(&r));let bytes=r.encode_to_vec();assert_eq!(ReviewRequest::decode(bytes.as_slice()).unwrap(),r);for marker in ["[LIGHT-FOOT]","Произвольный суффикс","test 05.10"] {
     r.title_suffix=marker.into();assert!(valid_request(&r));
 }
 r.title_suffix="bad\nsuffix".into();assert!(!valid_request(&r));
 r.title_suffix="x".repeat(101);assert!(!valid_request(&r));
 r.title_suffix="[LIGHT-FOOT]".into();
 r.source_sha256="bad".into();assert!(!valid_request(&r));}

 // Full registration/roster regression; only an isolated PostgreSQL schema,
 // no Bitrix, no RabbitMQ, no network requests.
 #[tokio::test]
 #[ignore = "requires REVIEW_TEST_DATABASE_URL (isolated PostgreSQL test database)"]
 async fn notification_roster_no_backfill() -> anyhow::Result<()> {
     let dsn=env::var("REVIEW_TEST_DATABASE_URL")?;
     let pool=PgPoolOptions::new().max_connections(1).connect(&dsn).await?;
     let schema=format!("review_notify_test_{}",Uuid::new_v4().simple());
     sqlx::query(&format!("CREATE SCHEMA {schema}")).execute(&pool).await?;
     sqlx::query(&format!("SET search_path TO {schema}")).execute(&pool).await?;
     let result: anyhow::Result<()> = async {
         sqlx::raw_sql(include_str!("schema.sql")).execute(&pool).await?;
         let (live_changes,_)=tokio::sync::broadcast::channel(16);
         let code=Arc::new(OnceLock::new());
         let _=code.set("local.test.1234".to_owned());
         let mut a=App{targets:CrmTargets::test(),
             db:pool.clone(),http:reqwest::Client::new(),portal:"review.example".into(),
             base:"https://review.example/".into(),app_code:code,webhook:None,
             notify_enabled:false,install_lock:Arc::new(Mutex::new(())),
             review_users:Arc::new(BTreeSet::from([336])),
             live_changes,live_tickets:Arc::new(Mutex::new(live::Tickets::default())),
             live_slots:Arc::new(tokio::sync::Semaphore::new(16)),
             live_auth_slots:Arc::new(tokio::sync::Semaphore::new(16)),
         };
         // Exercise the real broker::register, not a duplicate implementation.
         fn request(job:&str)->ReviewRequest{
             let b=b"%PDF-test".to_vec();
             ReviewRequest{request_id:format!("{job}--review-1"),job_id:job.into(),
                 document_type:"invoice".into(),assigned_user_id:0,filename:"test.pdf".into(),
                 source_sha256:digest(&b),original_document:b,recognized_fields_json:"{}".into(),
                 reason:"test".into(),source_revision:1,title_suffix:"[NOTIFY-TEST]".into()}
         }
         async fn add(a:&App,job:&str)->anyhow::Result<Uuid>{
             let r=request(job);let bytes=r.encode_to_vec();
             assert!(register(a,r,&bytes).await?);
             Ok(sqlx::query_scalar("SELECT id FROM reviews WHERE job_id=$1")
                 .bind(job).fetch_one(&a.db).await?)
         }
         async fn activation(db:&PgPool,uid:i64)->anyhow::Result<String>{
             Ok(sqlx::query_scalar("SELECT active_since::text FROM review_notification_users WHERE user_id=$1")
                 .bind(uid).fetch_one(db).await?)
         }
         async fn mark_sent(db:&PgPool,id:Uuid,uid:i64)->anyhow::Result<()>{
             sqlx::query("UPDATE review_notifications SET state='SENT' WHERE review_id=$1 AND user_id=$2")
                 .bind(id).bind(uid).execute(db).await?;Ok(())
         }
         let historical=add(&a,"historical").await?;
         sqlx::query("UPDATE reviews SET created_at=now()-interval '1 day' WHERE id=$1")
             .bind(historical).execute(&pool).await?;
         // Simulate historical pending jobs from pre-patch worker.
         sqlx::query("INSERT INTO review_notifications(review_id,user_id) VALUES($1,336),($1,296)")
             .bind(historical).execute(&pool).await?;
         notifications::sync_users(&pool,&[336]).await?;
         let initial=activation(&pool,336).await?;
         assert!(notifications::pending(&pool,&[336]).await?.is_empty());
         let first=add(&a,"first").await?;
         assert_eq!(notifications::pending(&pool,&[336]).await?,vec![(first,336)]);
         mark_sent(&pool,first,336).await?;

         // Adding a person preserves the other person's cutoff and sends no
         // old notices, even when old pending rows exist.
         notifications::sync_users(&pool,&[296,336]).await?;
         assert_eq!(initial,activation(&pool,336).await?);
         a.review_users=Arc::new(BTreeSet::from([296,336]));
         assert!(load_owned(&a,historical,296).await.is_ok()); // historical access remains
         assert!(notifications::pending(&pool,&[296,336]).await?.is_empty());
         assert_eq!(first,add(&a,"first").await?); // RabbitMQ redelivery
         assert!(notifications::pending(&pool,&[296,336]).await?.is_empty());
         let first_count:i64=sqlx::query_scalar("SELECT count(*) FROM review_notifications WHERE review_id=$1")
             .bind(first).fetch_one(&pool).await?;
         assert_eq!(first_count,1);
         let second=add(&a,"second").await?;
         assert_eq!(notifications::pending(&pool,&[296,336]).await?,vec![(second,296),(second,336)]);
         mark_sent(&pool,second,336).await?;

         // Same roster after restart preserves pending delivery, never SENT.
         let newcomer_cutoff=activation(&pool,296).await?;
         sqlx::raw_sql(include_str!("schema.sql")).execute(&pool).await?;
         notifications::sync_users(&pool,&[336,296]).await?;
         assert_eq!(newcomer_cutoff,activation(&pool,296).await?);
         assert_eq!(notifications::pending(&pool,&[296,336]).await?,vec![(second,296)]);
         mark_sent(&pool,second,296).await?;
         assert!(notifications::pending(&pool,&[296,336]).await?.is_empty());

         let before_removal=add(&a,"before-removal").await?;
         mark_sent(&pool,before_removal,336).await?;
         notifications::sync_users(&pool,&[336]).await?;
         a.review_users=Arc::new(BTreeSet::from([336]));
         assert!(notifications::pending(&pool,&[336]).await?.is_empty());
         let during_absence=add(&a,"during-absence").await?;
         mark_sent(&pool,during_absence,336).await?;
         notifications::sync_users(&pool,&[296,336]).await?;
         a.review_users=Arc::new(BTreeSet::from([296,336]));
         assert_ne!(newcomer_cutoff,activation(&pool,296).await?);
         assert!(notifications::pending(&pool,&[296,336]).await?.is_empty());
         let after_return=add(&a,"after-return").await?;
         assert_eq!(notifications::pending(&pool,&[296,336]).await?,vec![(after_return,296),(after_return,336)]);
         sqlx::query("UPDATE reviews SET state='SUBMITTED' WHERE id=$1")
             .bind(after_return).execute(&pool).await?;
         assert!(notifications::pending(&pool,&[296,336]).await?.is_empty());

         // Enter silent mode with a real outstanding notification. The same
         // mode-sync function is used by main() before the broker starts.
         let before_silence=add(&a,"before-silence").await?;
         mark_sent(&pool,before_silence,336).await?;
         assert_eq!(notifications::pending(&pool,&[296,336]).await?,vec![(before_silence,296)]);
         let mode=notifications::Mode::from_flags(true,Some("YES"))?;
         notifications::sync_mode(&pool,&[296,336],mode).await?;
         a.notify_enabled=mode.sends();
         let active:i64=sqlx::query_scalar("SELECT count(*) FROM review_notification_users WHERE active")
             .fetch_one(&pool).await?;
         assert_eq!(active,0);
         assert!(notifications::pending(&pool,&[296,336]).await?.is_empty());

         // New and old documents remain available to employees. REGISTERED
         // and WebSocket broadcasts still use the real registration path.
         let mut changes=a.live_changes.subscribe();
         let silent=add(&a,"during-silence").await?;
         assert_eq!(changes.try_recv().unwrap(),silent);
         assert!(load_owned(&a,historical,296).await.is_ok());
         assert!(load_owned(&a,silent,336).await.is_ok());
         assert!(load_owned(&a,silent,999).await.is_err());
         let registered:i64=sqlx::query_scalar("SELECT count(*) FROM review_outbox WHERE event_id=$1")
             .bind("during-silence--review-1--registered").fetch_one(&pool).await?;
         assert_eq!(registered,1);
         let silent_jobs:i64=sqlx::query_scalar("SELECT count(*) FROM review_notifications WHERE review_id=$1")
             .bind(silent).fetch_one(&pool).await?;
         assert_eq!(silent_jobs,0);
         // Calling the worker in silent mode must not consume or retry jobs.
         worker_once(&a).await.map_err(|e|anyhow::anyhow!("silent worker: {e:?}"))?;
         let attempts:i32=sqlx::query_scalar("SELECT attempts FROM review_notifications WHERE review_id=$1 AND user_id=296")
             .bind(before_silence).fetch_one(&pool).await?;
         assert_eq!(attempts,0);

         // Restart while silent and add a new authorized employee. No
         // notification registration even for a newly added user.
         let ids=[296,336,516];
         a.review_users=Arc::new(BTreeSet::from(ids));
         notifications::sync_mode(&pool,&ids,mode).await?;
         assert!(load_owned(&a,silent,516).await.is_ok());
         let silent_after_restart=add(&a,"silent-after-restart").await?;
         let n:i64=sqlx::query_scalar("SELECT count(*) FROM review_notifications WHERE review_id=$1")
             .bind(silent_after_restart).fetch_one(&pool).await?;
         assert_eq!(n,0);

         // Exit silent mode. The former PENDING remains in the audit table
         // but is older than the new activation cutoff and cannot be sent.
         let resumed=notifications::Mode::from_flags(true,Some("NO"))?;
         notifications::sync_mode(&pool,&ids,resumed).await?;
         a.notify_enabled=resumed.sends();
         assert!(notifications::pending(&pool,&ids).await?.is_empty());
         assert_eq!(silent,add(&a,"during-silence").await?); // redelivery
         assert!(notifications::pending(&pool,&ids).await?.is_empty());
         let resumed_doc=add(&a,"after-silence").await?;
         assert_eq!(notifications::pending(&pool,&ids).await?,
             vec![(resumed_doc,296),(resumed_doc,336),(resumed_doc,516)]);
         let states:Vec<(i64,String)>=sqlx::query_as("SELECT user_id,state FROM review_notifications WHERE review_id=$1 ORDER BY user_id")
             .bind(before_silence).fetch_all(&pool).await?;
         assert_eq!(states,vec![(296,"PENDING".to_owned()),(336,"SENT".to_owned())]);
         // A normal restart after leaving silence must preserve the new
         // eligibility cutoff and should not discard legitimate new jobs.
         let resumed_cutoff=activation(&pool,296).await?;
         notifications::sync_mode(&pool,&ids,resumed).await?;
         assert_eq!(resumed_cutoff,activation(&pool,296).await?);
         assert_eq!(notifications::pending(&pool,&ids).await?,
             vec![(resumed_doc,296),(resumed_doc,336),(resumed_doc,516)]);
         Ok(())
     }.await;
     sqlx::query("SET search_path TO public").execute(&pool).await?;
     sqlx::query(&format!("DROP SCHEMA {schema} CASCADE")).execute(&pool).await?;
     result
 }
}

#[cfg(test)]
#[test]
fn unified_document_review_word_original() {
    let mut r = ReviewRequest {
        request_id: "inv-synthetic--review-1".into(),
        job_id: "inv-synthetic".into(),
        document_type: "invoice".into(),
        assigned_user_id: 1,
        filename: "synthetic.docx".into(),
        original_document: b"PK\x03\x04".to_vec(),
        recognized_fields_json: "{}".into(),
        reason: "Synthetic test".into(),
        source_revision: 1,
        title_suffix: "[TEST]".into(),
        ..Default::default()
    };
    r.source_sha256 = digest(&r.original_document);
    assert!(valid_request(&r));
    r.original_document[0] = 0;
    assert!(!valid_request(&r));
    r.original_document = vec![0xd0,0xcf,0x11,0xe0,0xa1,0xb1,0x1a,0xe1];
    r.filename = "synthetic.doc".into();
    r.source_sha256 = digest(&r.original_document);
    assert!(valid_request(&r));
    r.filename = "synthetic.docx".into();
    assert!(!valid_request(&r));
}
