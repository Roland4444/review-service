// Final-result validation and atomic commit. The stored DECISION is authoritative.
use super::{wire::{ReviewEvent,ReviewFinalResult}, *};
use anyhow::Result;
use prost::Message;

pub(super) fn can_retry_create(state: &str, document_type: &str, error: Option<&str>) -> bool {
    state == "RECONCILE" && document_type == "invoice" && error.is_some_and(|error|
        error.starts_with("invoice contract resolution: ")
            || error == "stated contract not found for invoice parties and date")
}

pub(super) fn can_force_create(state: &str, document_type: &str, error: Option<&str>) -> bool {
    can_retry_create(state, document_type, error)
        || (state == "RECONCILE" && document_type == "invoice"
            && error == Some("possible historical invoice with same number; review before adding"))
}

pub(super) async fn retry_create(
    State(a): State<App>, Path(id): Path<Uuid>, Form(f): Form<HashMap<String, String>>,
) -> R<axum::response::Redirect> {
    let uid = session_user(&a, required(&f, "session")?).await?;
    let version = required(&f, "version")?.parse::<i64>().map_err(|_| bad("version_invalid"))?;
    let r = load_owned(&a, id, uid).await?;
    let force = match f.get("force_create").map(String::as_str) {
        None => false,
        Some("yes") => true,
        _ => return Err(conflict()),
    };
    let allowed = if force {
        a.targets.invoice == 1084 && can_force_create(&r.state, &r.effective_type, r.final_error.as_deref())
    } else {
        can_retry_create(&r.state, &r.effective_type, r.final_error.as_deref())
    };
    if r.version != version || r.document_type != "invoice" || r.resolved_item_id.is_some()
        || !allowed
    {
        return Err(conflict());
    }

    let mut tx = a.db.begin().await.map_err(db_err)?;
    let changed = sqlx::query(
        "UPDATE reviews SET state='SUBMITTED',version=version+1
         WHERE id=$1 AND version=$2 AND state='RECONCILE' AND finalized_at IS NOT NULL")
        .bind(id).bind(version).execute(&mut *tx).await.map_err(db_err)?.rows_affected();
    if changed != 1 { return Err(conflict()); }
    let original_id = format!("{}--decision", r.request_id);
    let original: Vec<u8> = sqlx::query_scalar("SELECT payload FROM review_outbox WHERE event_id=$1 AND request_id=$2")
        .bind(&original_id).bind(&r.request_id).fetch_one(&mut *tx).await.map_err(db_err)?;
    let mut event = ReviewEvent::decode(original.as_slice()).map_err(|_| conflict())?;
    if event.event_id != original_id || event.kind != "DECISION" || event.decision != "CONFIRMED"
        || event.document_type != "invoice" || event.review_id != id.to_string()
        || event.request_id != r.request_id || event.source_sha256 != r.original_sha256
        || event.source_revision != r.source_revision as u64
    {
        return Err(conflict());
    }
    event.event_id = format!("{}--retry-{version}", r.request_id);
    if !valid_id(&event.event_id) { return Err(conflict()); }
    event.kind = if force { "FORCE_CREATE" } else { "RETRY_CREATE" }.into();
    event.editor_user_id = uid as u64;
    broker::enqueue(&mut tx, &event).await.map_err(db_err)?;
    sqlx::query("INSERT INTO review_create_retries(event_id,review_id,requested_by,previous_error,force_create) VALUES($1,$2,$3,$4,$5)")
        .bind(&event.event_id).bind(id).bind(uid).bind(r.final_error.as_deref().unwrap_or_default())
        .bind(force)
        .execute(&mut *tx).await.map_err(db_err)?;
    tx.commit().await.map_err(db_err)?;
    live::changed(&a, id);
    Ok(axum::response::Redirect::to(&format!("{}cabinet?review_id={}",a.base,id)))
}

fn valid_outcome(r:&ReviewFinalResult,e:&ReviewEvent,targets:CrmTargets)->bool {
    let action_ok = match e.kind.as_str() {
        "DECISION" => r.decision_event_id == format!("{}--decision", r.request_id),
        "RETRY_CREATE" | "FORCE_CREATE" => r.decision_event_id.starts_with(&format!("{}--retry-", r.request_id))
            && r.document_type == "invoice" && e.decision == "CONFIRMED"
            && (e.kind != "FORCE_CREATE" || targets.invoice == 1084),
        _ => false,
    };
    if !valid_id(&r.request_id) || !action_ok
        || r.request_id!=e.request_id || r.decision_event_id!=e.event_id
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
    if r.decision_event_id != format!("{}--decision",r.request_id) {
        let retry: Option<(Option<String>,Vec<u8>,bool)> = sqlx::query_as(
            "SELECT t.result_sha256,o.payload,t.force_create FROM review_create_retries t JOIN review_outbox o USING (event_id)
             WHERE t.event_id=$1 AND t.review_id=$2 AND o.request_id=$3")
            .bind(&r.decision_event_id).bind(id).bind(&r.request_id).fetch_optional(&mut *tx).await?;
        let Some((retry_hash,payload,force))=retry else{return Ok(false)};
        if let Some(old)=retry_hash {return Ok(old==hash)}
        if !matches!(state.as_str(),"SUBMITTED"|"ACKNOWLEDGED") || old_hash.is_none() {return Ok(false)}
        let Ok(event)=ReviewEvent::decode(payload.as_slice()) else{return Ok(false)};
        let expected_kind = if force { "FORCE_CREATE" } else { "RETRY_CREATE" };
        if event.kind!=expected_kind || !valid_outcome(&r,&event,a.targets){return Ok(false)}
        sqlx::query("UPDATE review_create_retries SET result_sha256=$1,result_status=$2,result_error=NULLIF($3,''),completed_at=now() WHERE event_id=$4")
            .bind(&hash).bind(&r.status).bind(&r.error).bind(&r.decision_event_id).execute(&mut *tx).await?;
    } else {
        if let Some(old)=old_hash {return Ok(old==hash)}
        if !matches!(state.as_str(),"SUBMITTED"|"ACKNOWLEDGED"){return Ok(false)}
        let payload:Option<Vec<u8>>=sqlx::query_scalar("SELECT payload FROM review_outbox WHERE event_id=$1 AND request_id=$2")
            .bind(&r.decision_event_id).bind(&r.request_id).fetch_optional(&mut *tx).await?;
        let Some(payload)=payload else{return Ok(false)};
        let Ok(event)=ReviewEvent::decode(payload.as_slice()) else{return Ok(false)};
        if event.kind!="DECISION" || !valid_outcome(&r,&event,a.targets){return Ok(false)}
    }
    let item=(r.item_id!=0).then_some(r.item_id as i64);
    let entity=(r.entity_type_id!=0).then_some(r.entity_type_id as i64);
    let detail=if matches!(r.status.as_str(),"CREATED"|"EXISTING"|"NOT_DOCUMENT") {""}else{r.error.as_str()};
    sqlx::query("UPDATE reviews SET state=$1,final_payload_sha256=COALESCE(final_payload_sha256,$2),final_error=NULLIF($3,''),finalized_at=now(),resolved_item_id=$4,resolved_entity_type_id=$5,version=version+1,acknowledged_at=COALESCE(acknowledged_at,now()),selected_type=$6 WHERE id=$7")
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
    #[test]
    fn card_retry_is_limited_to_a_proven_pre_create_failure() {
        let error = Some("invoice contract resolution: Invalid contract ID in list row");
        assert!(can_retry_create("RECONCILE", "invoice", error));
        assert!(!can_retry_create("RECONCILE", "contract", error));
        assert!(!can_retry_create("SUBMITTED", "invoice", error));
        assert!(!can_retry_create("RECONCILE", "invoice", Some("create result uncertain")));
        assert!(!can_retry_create("RECONCILE", "invoice", Some("possible historical invoice with same number; review before adding")));
        assert!(can_force_create("RECONCILE", "invoice", Some("possible historical invoice with same number; review before adding")));
        assert!(!can_force_create("RECONCILE", "invoice", Some("create result uncertain")));
    }

    #[test]
    fn retry_result_requires_the_exact_retry_event() {
        let (mut r,mut e)=pair();
        e.kind="RETRY_CREATE".into();
        e.event_id=format!("{}--retry-3",e.request_id);
        e.corrected_fields_json=r#"{"document_type":"invoice"}"#.into();
        r.document_type="invoice".into();
        r.entity_type_id=1084;
        r.decision_event_id=e.event_id.clone();
        let prod=CrmTargets::checked(1084,1078).unwrap();
        assert!(valid_outcome(&r,&e,prod));
        e.kind="FORCE_CREATE".into();
        assert!(valid_outcome(&r,&e,prod));
        r.entity_type_id=1134;
        assert!(!valid_outcome(&r,&e,CrmTargets::test()));
        r.entity_type_id=1084;
        r.decision_event_id=format!("{}--decision",e.request_id);
        assert!(!valid_outcome(&r,&e,prod));
    }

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
        sqlx::raw_sql(include_str!("create_retry.sql")).execute(&pool).await?;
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

        let retry_review = Uuid::new_v4();
        let (mut failed,mut decision)=pair();
        decision.request_id="invoice--review-1".into();
        decision.event_id=format!("{}--decision",decision.request_id);
        decision.review_id=retry_review.to_string();
        decision.document_type="invoice".into();
        decision.corrected_fields_json=r#"{"document_type":"invoice"}"#.into();
        failed.request_id=decision.request_id.clone();
        failed.decision_event_id=decision.event_id.clone();
        failed.review_id=decision.review_id.clone();
        failed.document_type="invoice".into();
        failed.item_id=0;
        failed.entity_type_id=0;
        failed.status="RECONCILE".into();
        failed.error="invoice contract resolution: Invalid contract ID in list row".into();
        sqlx::query("INSERT INTO reviews(id,job_id,request_id,source_revision,document_type,request_sha256,assigned_user_id,reason,filename,original,original_sha256,initial_fields,state,version)
                     VALUES($1,'invoice-job',$2,1,'invoice','test',0,'test','test.pdf',$3,$4,'{}'::jsonb,'ACKNOWLEDGED',2)")
            .bind(retry_review).bind(&failed.request_id).bind(b"%PDF-test".as_slice()).bind(&failed.source_sha256).execute(&pool).await?;
        sqlx::query("INSERT INTO review_outbox(event_id,request_id,payload) VALUES($1,$2,$3)")
            .bind(&decision.event_id).bind(&decision.request_id).bind(decision.encode_to_vec()).execute(&pool).await?;
        let original_result=failed.encode_to_vec();
        assert!(commit(&a,failed.clone(),&original_result).await?);
        let session=make_session(&a,336).await.expect("test session");
        let form=HashMap::from([("session".into(),session),("version".into(),"3".into())]);
        let _=retry_create(State(a.clone()),Path(retry_review),Form(form.clone())).await.expect("enqueue retry");
        assert!(retry_create(State(a.clone()),Path(retry_review),Form(form)).await.is_err());
        assert!(commit(&a,failed.clone(),&original_result).await?);

        let mut recovered=failed;
        recovered.decision_event_id=format!("{}--retry-3",recovered.request_id);
        recovered.status="CREATED".into();
        recovered.item_id=77;
        recovered.entity_type_id=1134;
        recovered.error.clear();
        let retry_result=recovered.encode_to_vec();
        assert!(commit(&a,recovered.clone(),&retry_result).await?);
        assert!(commit(&a,recovered,&retry_result).await?);
        let row=load_owned(&a,retry_review,336).await.expect("completed retry");
        assert_eq!(row.state,"CREATED");
        assert_eq!(row.version,5);
        assert_eq!(row.resolved_item_id,Some(77));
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
