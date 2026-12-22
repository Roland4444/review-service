// Final-result validation and atomic commit. The stored DECISION is authoritative.
use super::{wire::{ReviewEvent,ReviewFinalResult}, *};
use anyhow::Result;
use prost::Message;

fn valid_outcome(r:&ReviewFinalResult,e:&ReviewEvent,targets:CrmTargets)->bool {
    if !valid_id(&r.request_id) || r.decision_event_id!=format!("{}--decision",r.request_id)
        || r.request_id!=e.request_id || r.decision_event_id!=e.event_id || e.kind!="DECISION"
        || r.review_id!=e.review_id || r.source_sha256!=e.source_sha256
        || r.source_revision==0 || r.source_revision>i64::MAX as u64
        || r.source_revision!=e.source_revision || r.error.chars().count()>1000 {
        return false
    }
    let Ok(fields)=serde_json::from_str::<Value>(&e.corrected_fields_json) else{return false};
    let selected=strv(&fields,"document_type");
    let selected=if selected.is_empty() && e.decision=="NOT_DOCUMENT" {"other"}else{selected};
    if r.document_type!=selected {return false}
    let has_item=r.item_id>0 && r.item_id<=i64::MAX as u64;
    let no_item=r.item_id==0 && r.entity_type_id==0;
    match r.status.as_str() {
        "NOT_DOCUMENT"=>e.decision=="NOT_DOCUMENT" && other_kind(selected) && no_item,
        "CREATED"|"EXISTING"=>{
            // An invoice review may resolve to the already-existing exact-source contract.
            e.decision=="CONFIRMED" && crm_kind(selected) && has_item &&
            (r.entity_type_id==(if selected=="invoice" {targets.invoice}else{targets.contract})
             || (r.status=="EXISTING" && selected=="invoice" && r.entity_type_id==targets.contract))
        }
        "VALIDATION_FAILED"|"REJECTED"|"DRY_RUN"|"RECONCILE"=>
            e.decision=="CONFIRMED" && crm_kind(selected) && no_item,
        _=>false,
    }
}
pub async fn commit(a:&App,r:ReviewFinalResult,body:&[u8])->Result<bool>{
    let started=std::time::Instant::now();
    let Ok(id)=Uuid::parse_str(&r.review_id) else{return Ok(false)};
    if r.source_revision==0 || r.source_revision>i64::MAX as u64 {return Ok(false)}
    let hash=digest(body);
    let mut tx=a.db.begin().await?;
    // Serialize concurrent redeliveries and check immutable request identity.
    let row:Option<(String,Option<String>)>=sqlx::query_as(
        "SELECT state,final_payload_sha256 FROM reviews WHERE id=$1 AND request_id=$2 AND original_sha256=$3 AND source_revision=$4 FOR UPDATE")
        .bind(id).bind(&r.request_id).bind(&r.source_sha256).bind(r.source_revision as i64)
        .fetch_optional(&mut *tx).await?;
    let Some((state,old_hash))=row else{return Ok(false)};
    if let Some(old)=old_hash {return Ok(old==hash)}
    if !matches!(state.as_str(),"SUBMITTED"|"ACKNOWLEDGED"){return Ok(false)}
    let payload:Option<Vec<u8>>=sqlx::query_scalar("SELECT payload FROM review_outbox WHERE event_id=$1 AND request_id=$2")
        .bind(&r.decision_event_id).bind(&r.request_id).fetch_optional(&mut *tx).await?;
    let Some(payload)=payload else{return Ok(false)};
    let Ok(event)=ReviewEvent::decode(payload.as_slice()) else{return Ok(false)};
    if !valid_outcome(&r,&event,a.targets){return Ok(false)}
    let item=(r.item_id!=0).then_some(r.item_id as i64);
    let entity=(r.entity_type_id!=0).then_some(r.entity_type_id as i64);
    let detail=if matches!(r.status.as_str(),"CREATED"|"EXISTING"|"NOT_DOCUMENT") {""}else{r.error.as_str()};
    sqlx::query("UPDATE reviews SET state=$1,final_payload_sha256=$2,final_error=NULLIF($3,''),finalized_at=now(),resolved_item_id=$4,resolved_entity_type_id=$5,version=version+1,acknowledged_at=COALESCE(acknowledged_at,now()),selected_type=$6 WHERE id=$7")
        .bind(&r.status).bind(hash).bind(detail).bind(item).bind(entity).bind(&r.document_type).bind(id)
        .execute(&mut *tx).await?;
    sqlx::query("UPDATE review_outbox SET received_at=COALESCE(received_at,now()) WHERE event_id=$1")
        .bind(&r.decision_event_id).execute(&mut *tx).await?;
    tx.commit().await?;
    review_trace("REVIEW_FINAL_RESULT_COMMIT",&r.request_id,started.elapsed().as_millis());
    println!("[REVIEW FINAL] {} status={} entity={} item={}",r.request_id,r.status,r.entity_type_id,r.item_id);
    live::changed(a,id); // both cabinet and document sockets read committed DB revision
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn pair()->(ReviewFinalResult,ReviewEvent){
        let e=ReviewEvent{request_id:"job--review-1".into(),event_id:"job--review-1--decision".into(),
            kind:"DECISION".into(),review_id:Uuid::nil().to_string(),source_sha256:"a".repeat(64),
            source_revision:1,corrected_fields_json:r#"{"document_type":"specification"}"#.into(),decision:"CONFIRMED".into(),..Default::default()};
        let r=ReviewFinalResult{request_id:e.request_id.clone(),decision_event_id:e.event_id.clone(),review_id:e.review_id.clone(),
            source_sha256:e.source_sha256.clone(),source_revision:1,document_type:"specification".into(),status:"CREATED".into(),
            entity_type_id:1140,item_id:58,error:String::new()};
        (r,e)
    }
    #[test]fn exact_source_and_real_item(){
        let (mut r,e)=pair();assert!(valid_outcome(&r,&e,CrmTargets::test()));
        let prod=CrmTargets::checked(1084,1078).unwrap();
        assert!(!valid_outcome(&r,&e,prod));
        r.entity_type_id=1078;
        assert!(valid_outcome(&r,&e,prod));
        assert!(!valid_outcome(&r,&e,CrmTargets::test()));
        r.entity_type_id=1140;
        let b=r.encode_to_vec();assert_eq!(ReviewFinalResult::decode(b.as_slice()).unwrap(),r);
        r.item_id=0;assert!(!valid_outcome(&r,&e,CrmTargets::test()));r.item_id=58;
        r.entity_type_id=1078;assert!(!valid_outcome(&r,&e,CrmTargets::test()));r.entity_type_id=1140;
        r.source_sha256="b".repeat(64);assert!(!valid_outcome(&r,&e,CrmTargets::test()));
    }
    #[test]fn terminal_failures_do_not_claim_item(){
        let (mut r,e)=pair();r.item_id=0;r.entity_type_id=0;
        for status in ["RECONCILE","REJECTED","VALIDATION_FAILED","DRY_RUN"] {
            r.status=status.into();assert!(valid_outcome(&r,&e,CrmTargets::test()));
        }
        r.status="NOT_DOCUMENT".into();assert!(!valid_outcome(&r,&e,CrmTargets::test()));
    }
    #[test]fn non_document_and_cross_family_duplicate(){
        let (mut r,mut e)=pair();
        e.corrected_fields_json=r#"{"document_type":"other"}"#.into();e.decision="NOT_DOCUMENT".into();
        r.document_type="other".into();r.status="NOT_DOCUMENT".into();r.item_id=0;r.entity_type_id=0;
        assert!(valid_outcome(&r,&e,CrmTargets::test()));r.item_id=58;assert!(!valid_outcome(&r,&e,CrmTargets::test()));
        e.corrected_fields_json=r#"{"document_type":"invoice"}"#.into();e.decision="CONFIRMED".into();
        r.document_type="invoice".into();r.status="EXISTING".into();r.entity_type_id=1140;assert!(valid_outcome(&r,&e,CrmTargets::test()));
        r.status="CREATED".into();assert!(!valid_outcome(&r,&e,CrmTargets::test()));
        let prod=CrmTargets::checked(1084,1078).unwrap();
        r.entity_type_id=1084;
        assert!(valid_outcome(&r,&e,prod));
        assert!(!valid_outcome(&r,&e,CrmTargets::test()));
        r.entity_type_id=1078;
        r.status="EXISTING".into();
        assert!(valid_outcome(&r,&e,prod));
    }

    #[tokio::test]
    #[ignore = "requires REVIEW_TEST_DATABASE_URL (isolated PostgreSQL test database)"]
    async fn final_commit_and_migration() -> anyhow::Result<()> {
        let dsn=env::var("REVIEW_TEST_DATABASE_URL")?;
        let pool=PgPoolOptions::new().max_connections(1).connect(&dsn).await?;
        let schema=format!("review_test_{}",Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE SCHEMA {schema}")).execute(&pool).await?;
        sqlx::query(&format!("SET search_path TO {schema}")).execute(&pool).await?;
        sqlx::raw_sql(include_str!("schema.sql")).execute(&pool).await?;
        let (r,e)=pair();
        let id=Uuid::parse_str(&r.review_id)?;
        sqlx::query("INSERT INTO reviews(id,job_id,request_id,source_revision,document_type,request_sha256,assigned_user_id,reason,filename,original,original_sha256,initial_fields,state,version) VALUES($1,'job',$2,1,'specification','test',0,'test','test.pdf',$3,$4,'{}'::jsonb,'ACKNOWLEDGED',2)")
            .bind(id).bind(&r.request_id).bind(b"%PDF-test".as_slice()).bind(&r.source_sha256).execute(&pool).await?;
        sqlx::query("INSERT INTO review_outbox(event_id,request_id,payload) VALUES($1,$2,$3)")
            .bind(&e.event_id).bind(&e.request_id).bind(e.encode_to_vec()).execute(&pool).await?;
        let (live_changes,mut updates)=tokio::sync::broadcast::channel(16);
        let a=App{targets:CrmTargets::test(),db:pool.clone(),http:reqwest::Client::new(),portal:"review.example".into(),
            base:"https://review.example/".into(),app_code:Arc::new(OnceLock::new()),webhook:None,
            notify_enabled:false,install_lock:Arc::new(Mutex::new(())),review_users:Arc::new(BTreeSet::from([336])),
            live_changes,live_tickets:Arc::new(Mutex::new(live::Tickets::default())),
            live_slots:Arc::new(tokio::sync::Semaphore::new(16)),live_auth_slots:Arc::new(tokio::sync::Semaphore::new(16))};
        let body=r.encode_to_vec();
        assert!(commit(&a,r.clone(),&body).await?);
        assert_eq!(updates.try_recv()?,id);
        let row=load_owned(&a,id,336).await.expect("review row");
        assert_eq!(row.state,"CREATED");assert_eq!(row.version,3);
        assert_eq!(row.resolved_item_id,Some(58));assert_eq!(row.resolved_entity_type_id,Some(1140));
        assert!(commit(&a,r.clone(),&body).await?); // duplicate is accepted, not applied
        assert!(updates.try_recv().is_err());
        let mut conflict=r;conflict.item_id=59;
        assert!(!commit(&a,conflict.clone(),&conflict.encode_to_vec()).await?);
        // Full startup migration runs again with final states already in DB.
        sqlx::raw_sql(include_str!("schema.sql")).execute(&pool).await?;
        let row=load_owned(&a,id,336).await.expect("review survives migration");
        assert_eq!(row.state,"CREATED");assert_eq!(row.version,3);
        assert!(!needs_attention(&row.state));
        assert!(edit_page(&a,&row,"test-session").0.contains("/crm/type/1140/details/58/"));
        sqlx::query("SET search_path TO public").execute(&pool).await?;
        sqlx::query(&format!("DROP SCHEMA {schema} CASCADE")).execute(&pool).await?;
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn configured_final_targets(){
    let targets=CrmTargets::checked(1084,1078).unwrap();
    // Exercise full validation using the module's existing fixture in tests below.
    assert_ne!(targets,CrmTargets::test());
    assert!(CrmTargets::checked(1084,1084).is_err());
}
