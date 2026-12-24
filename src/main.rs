use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Form, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post}, Json, Router,
};
mod broker;
mod wire;
mod live;
mod ru;
mod final_result;
mod notifications;
use chrono::NaiveDate;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::{collections::{HashMap,BTreeSet}, env, sync::{Arc, OnceLock}, time::Duration};
use tokio::sync::Mutex;
use uuid::Uuid;

const MAX_FILE: usize = 7 * 1024 * 1024;
const INVOICE_FIELDS: &[(&str, &str)] = &[
    ("invoice_number", "Номер счёта"), ("invoice_date", "Дата счёта (ГГГГ-ММ-ДД)"),
    ("amount_kopecks", "Сумма в копейках (целое число)"), ("currency", "Валюта"),
    ("vat_code", "НДС"),
    ("supplier_name", "Поставщик"), ("supplier_inn", "ИНН поставщика"),
    ("supplier_kpp", "КПП поставщика"), ("payer_name", "Плательщик"),
    ("payer_inn", "ИНН плательщика"), ("supplier_bank", "Название банка"),
    ("supplier_bik", "БИК"), ("supplier_account", "Счёт получателя"),
    ("supplier_corr_account", "Корреспондентский счёт"), ("treasury_eks", "Казначейский ЕКС"),
    ("stated_contract_number", "Номер договора"), ("stated_contract_date", "Дата договора"),
    ("payment_purpose", "Назначение платежа"), ("payment_description", "Описание платежа"),
    ("cost_article", "Статья затрат"), ("handwritten_note", "Рукописная пометка"),
];

const CONTRACT_FIELDS: &[(&str,&str)] = &[
 ("own_number","Номер документа"),("own_date","Дата документа (ГГГГ-ММ-ДД)"),
 ("our_name","Наша организация"),("our_inn","Наш ИНН"),
 ("counterparty_name","Контрагент"),("counterparty_inn","ИНН контрагента"),
 ("subject","Предмет"),("amount_rub","Сумма в рублях (пусто, если не установлена)"),
 ("currency","Валюта"),("base_number","Номер основного договора"),("base_date","Дата основного договора"),
 ("valid_from","Действует с"),("valid_to","Действует до"),("payment_terms","Условия оплаты")
];
fn is_contract(kind:&str)->bool {matches!(kind,"contract"|"supplement"|"specification")}
const VAT_OPTIONS: &[(&str,&str)] = &[("0%","0 %"),("5%","5 %"),("7%","7 %"),("10%","10 %"),("20%","20 %"),("22%","22 %"),("exempt","Без НДС"),("mixed","Смешанный")];
fn vat_label(code:&str)->Option<&'static str>{
    VAT_OPTIONS.iter().find(|(k,_)|*k==code).map(|(_,label)|*label)
}
fn field_list(kind:&str)->&'static [(&'static str,&'static str)] {if kind=="invoice" {INVOICE_FIELDS}else{CONTRACT_FIELDS}}
fn crm_kind(kind:&str)->bool {kind=="invoice"||is_contract(kind)}
fn other_kind(kind:&str)->bool {matches!(kind,"act"|"upd"|"vat_invoice"|"other")}
fn label_kind(kind:&str)->&'static str {match kind {"invoice"=>"Счёт","contract"=>"Договор","supplement"=>"Дополнительное соглашение","specification"=>"Спецификация","act"=>"Акт","upd"=>"УПД","vat_invoice"=>"Счёт-фактура","other"=>"Прочий документ",_=>"Документ"}}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CrmTargets { invoice: u64, contract: u64 }
impl CrmTargets {
    fn checked(invoice:u64,contract:u64)->anyhow::Result<Self>{
        anyhow::ensure!(invoice>0 && contract>0 && invoice<=i64::MAX as u64 && contract<=i64::MAX as u64 && invoice!=contract,"invalid CRM target IDs");
        Ok(Self{invoice,contract})
    }
    #[cfg(test)]
    fn test()->Self{Self{invoice:1134,contract:1140}}
}
#[derive(Clone)]
struct App {
    targets: CrmTargets,
    db: PgPool, http: reqwest::Client, portal: String, base: String,
    app_code: Arc<OnceLock<String>>, webhook: Option<reqwest::Url>, notify_enabled: bool,
    install_lock: Arc<Mutex<()>>, review_users: Arc<BTreeSet<i64>>,
    live_changes: tokio::sync::broadcast::Sender<Uuid>,
    live_slots: Arc<tokio::sync::Semaphore>,
    live_auth_slots: Arc<tokio::sync::Semaphore>,
    live_tickets: Arc<Mutex<live::Tickets>>,
}
#[derive(Debug)]
struct ErrApi(StatusCode, &'static str);
type R<T> = Result<T, ErrApi>;
impl IntoResponse for ErrApi {
    fn into_response(self) -> Response { (self.0, Json(json!({"error":self.1,"message":ru::api_error(self.1)}))).into_response() }
}
fn bad(s: &'static str) -> ErrApi { ErrApi(StatusCode::BAD_REQUEST,s) }
fn parse_review_users(raw:&str)->anyhow::Result<BTreeSet<i64>> {
    let ids=raw.split(',').map(|s|s.trim().parse::<i64>()).collect::<Result<BTreeSet<_>,_>>()?;
    anyhow::ensure!(!ids.is_empty() && ids.iter().all(|id|*id>0),"REVIEW_USER_IDS must contain positive user IDs");
    Ok(ids)
}
fn require_reviewer(a:&App,uid:i64)->R<()> { if a.review_users.contains(&uid){Ok(())}else{Err(denied())} }
fn review_trace(event:&str,id:&str,elapsed_ms:u128) {
    let row=json!({"service":"review","event":event,"id":id,"unix_ms":chrono::Utc::now().timestamp_millis(),"pid":std::process::id(),"elapsed_ms":elapsed_ms as u64}).to_string();
    println!("{row}");
    let path=env::var("SBIS_TRANSPORT_LOG").unwrap_or_else(|_|"review-timings.jsonl".into());
    use std::io::Write;
    if let Err(e)=std::fs::OpenOptions::new().create(true).append(true).open(path).and_then(|mut f|f.write_all(format!("{row}\n").as_bytes())){
        eprintln!("[REVIEW] timing log write failed: {}",e.kind());
    }
}
fn denied() -> ErrApi { ErrApi(StatusCode::FORBIDDEN,"access_denied") }
fn missing() -> ErrApi { ErrApi(StatusCode::NOT_FOUND,"not_found") }
fn conflict() -> ErrApi { ErrApi(StatusCode::CONFLICT,"state_or_version_conflict") }
fn db_err(_: sqlx::Error) -> ErrApi { eprintln!("database operation failed"); ErrApi(StatusCode::INTERNAL_SERVER_ERROR,"database_error") }
fn remote() -> ErrApi { ErrApi(StatusCode::BAD_GATEWAY,"bitrix_request_failed") }
fn digest(b: &[u8]) -> String { format!("{:x}", Sha256::digest(b)) }
fn esc(s: &str) -> String { s.replace('&',"&amp;").replace('<',"&lt;").replace('>',"&gt;").replace('"',"&quot;").replace('\'',"&#39;") }
fn scalar(v: &Value) -> String { match v {Value::String(s)=>s.clone(),Value::Number(n)=>n.to_string(),_=>String::new()} }
fn strv<'a>(v:&'a Value,k:&str)->&'a str {v.get(k).and_then(Value::as_str).unwrap_or("")}
fn valid_id(s:&str)->bool {!s.is_empty() && s.len()<=160 && s.bytes().all(|c|c.is_ascii_alphanumeric() || b"-_: .".contains(&c)) && !s.contains(' ')}
fn required<'a>(m:&'a HashMap<String,String>,k:&str)->R<&'a str> {m.get(k).map(String::as_str).filter(|s|!s.is_empty()).ok_or_else(denied)}
fn valid_app_code(s:&str)->bool {s.starts_with("local.") && s.len()>6 && s.len()<=160 && s.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'.'||b==b'_')}
fn app_code(a:&App)->R<&str>{a.app_code.get().map(String::as_str).ok_or_else(||ErrApi(StatusCode::SERVICE_UNAVAILABLE,"app_not_installed"))}
fn link(a:&App,id:Uuid)->R<String> {Ok(format!("https://{}/marketplace/view/{}/?params%5Breview_id%5D={}",a.portal,app_code(a)?,id))}
fn webhook_url(raw:&str,portal:&str)->Option<reqwest::Url>{
    let mut u=reqwest::Url::parse(raw).ok()?;
    if u.scheme()!="https"||u.host_str()!=Some(portal)||u.port().is_some()||!u.username().is_empty()||u.password().is_some()||u.query().is_some()||u.fragment().is_some(){return None}
    let parts:Vec<&str>=u.path().trim_end_matches('/').split('/').collect();
    if parts.len()!=4||parts[0]!=""||parts[1]!="rest"||parts[2].is_empty()||!parts[2].bytes().all(|x|x.is_ascii_digit())||parts[3].is_empty()||!parts[3].bytes().all(|x|x.is_ascii_alphanumeric()||x==b'_'||x==b'-'){return None}
    let path=format!("{}/",u.path().trim_end_matches('/'));u.set_path(&path);Some(u)
}

async fn headers(State(a):State<App>, req:axum::extract::Request,next:Next)->Response {
    // Log the handshake outcome, even when Axum rejects the Upgrade extractor
    // before the handler runs. Never log cookie values, tickets or query strings.
    let ws_probe=if req.uri().path()=="/live" {
        let h=req.headers();
        Some((h.contains_key(header::UPGRADE),h.contains_key(header::CONNECTION),
            h.contains_key(header::ORIGIN),h.contains_key(header::COOKIE),
            h.contains_key("sec-websocket-protocol")))
    }else{None};
    let ticket_probe=if req.uri().path()=="/live/ticket"{
        let h=req.headers();
        let origin=match h.get(header::ORIGIN).and_then(|v|v.to_str().ok()){
            None=>"missing",Some("null")=>"null",Some(_)=>if live::origin_allowed(&a.base,h){"same"}else{"foreign"}
        };
        Some((origin,h.contains_key(header::COOKIE),h.get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()).map_or(false,|v|v.starts_with("application/json"))))
    }else{None};
    let mut res=next.run(req).await;
    if let Some((origin,cookie,json_body))=ticket_probe{
        println!("[REVIEW_WS_TICKET_HTTP] status={} origin={} cookie={} json={}",res.status().as_u16(),origin,cookie,json_body);
    }
    if let Some((upgrade,connection,origin,cookie,protocol))=ws_probe {
        println!("[REVIEW_WS_HTTP] status={} upgrade={} connection={} origin={} cookie={} protocol={}",
            res.status().as_u16(),upgrade,connection,origin,cookie,protocol);
    }
    let h=res.headers_mut();
    h.insert(header::CACHE_CONTROL,HeaderValue::from_static("no-store"));
    h.insert("referrer-policy",HeaderValue::from_static("no-referrer"));
    h.insert("x-content-type-options",HeaderValue::from_static("nosniff"));
    let csp=format!("default-src 'none'; script-src 'self' https://api.bitrix24.com; style-src 'unsafe-inline'; connect-src 'self' {}; frame-ancestors https://{}; form-action 'self'; base-uri 'none'",a.base.trim_end_matches("/sbis-review/").replacen("https://","wss://",1),a.portal);
    if let Ok(v)=HeaderValue::from_str(&csp){h.insert("content-security-policy",v);}
    res
}
fn safe_rest_code(v:&Value)->&str {
    v.get("error").and_then(Value::as_str).filter(|s|s.len()<=80 && s.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'_'||b==b'-')).unwrap_or("unknown")
}
async fn rest_raw(a:&App,method:&str,token:&str,mut params:Value)->R<Value>{
    params["auth"]=json!(token);
    let form:Vec<(String,String)>=params.as_object().ok_or_else(remote)?.iter().map(|(k,v)|(k.clone(),scalar(v))).collect();
    let r=a.http.post(format!("https://{}/rest/{}.json",a.portal,method)).form(&form).send().await.map_err(|e|{eprintln!("[B24] {} transport: timeout={} connect={}",method,e.is_timeout(),e.is_connect());remote()})?;
    let status=r.status();
    let v=r.json::<Value>().await.map_err(|_|{eprintln!("[B24] {} HTTP {} invalid JSON",method,status);remote()})?;
    if !status.is_success()||v.get("error").is_some(){
        let code=safe_rest_code(&v);
        eprintln!("[B24] {} HTTP {} code={}",method,status,code);
        if method=="user.current"&&code=="expired_token"{
            return Err(ErrApi(StatusCode::UNAUTHORIZED,"bitrix_token_expired"));
        }
        return Err(remote());
    }
    Ok(v)
}
fn rest_result(v:Value)->R<Value>{ if v.get("error").is_some(){Err(remote())}else{v.get("result").cloned().ok_or_else(remote)} }
async fn rest(a:&App,m:&str,t:&str,p:Value)->R<Value>{rest_result(rest_raw(a,m,t,p).await?)}
async fn token_app_code(a:&App,token:&str)->R<String> {
    let info=rest(a,"app.info",token,json!({})).await?;
    let code=strv(&info,"CODE");if !valid_app_code(code){eprintln!("[B24] app.info returned no valid local CODE");return Err(denied())} Ok(code.into())
}
async fn current(a:&App,token:&str)->R<i64>{
    let u=rest(a,"user.current",token,json!({})).await?;
    if matches!(u.get("ACTIVE"),Some(Value::Bool(false))) || strv(&u,"ACTIVE")=="N" {return Err(denied())}
    scalar(&u["ID"]).parse::<i64>().ok().filter(|n|*n>0).ok_or_else(denied)
}
async fn install(a:&App,token:&str)->R<()> {
    let _guard=a.install_lock.lock().await;
    if a.app_code.get().is_some(){return Ok(())}
    let code=token_app_code(a,token).await?;
    if rest(a,"user.admin",token,json!({})).await?!=json!(true){return Err(denied())}
    let placements=rest(a,"placement.get",token,json!({})).await?;
    let existing=placements.as_array().ok_or_else(remote)?.iter().find(|r|strv(r,"placement")=="REST_APP_URI");
    if let Some(r)=existing {if strv(r,"handler")!=a.base{return Err(conflict())}}
    else if rest(a,"placement.bind",token,json!({"PLACEMENT":"REST_APP_URI","HANDLER":a.base})).await?!=json!(true){return Err(remote())}
    sqlx::query("INSERT INTO b24_app(singleton,app_code) VALUES(true,$1) ON CONFLICT(singleton) DO NOTHING").bind(&code).execute(&a.db).await.map_err(db_err)?;
    let saved:String=sqlx::query_scalar("SELECT app_code FROM b24_app WHERE singleton=true").fetch_one(&a.db).await.map_err(db_err)?;
    if saved!=code{return Err(denied())}
    let _=a.app_code.set(code);
    Ok(())
}
// The same public SDK bootstrap page is served for GET and Bitrix's initial POST.
// Never trust the user ID in the incoming form or in client-side JavaScript.
async fn app_get()->Html<&'static str>{Html(include_str!("../assets/index.html"))}
async fn app_post()->Html<&'static str>{app_get().await}
async fn index_js()->Response{([(header::CONTENT_TYPE,"application/javascript; charset=utf-8")],include_str!("../assets/review-index.js")).into_response()}
// Same login contract as the working ID-Control: JSON token -> verified user -> cookie.
#[derive(serde::Deserialize)]
struct BitrixStart { domain: String, access_token: String }
async fn auth_post(State(a):State<App>,Json(f):Json<BitrixStart>)->R<Response> {
    if f.domain.trim().to_ascii_lowercase()!=a.portal || !(12..=4096).contains(&f.access_token.len()) {return Err(denied())}
    let uid=current(&a,&f.access_token).await?;
    require_reviewer(&a,uid)?;
    let session=make_session(&a,uid).await?;
    // Registration of links is separate from authentication. A REST placement
    // failure must not block a verified employee from opening their cabinet.
    if a.app_code.get().is_none() {
        let service=a.clone(); let token=f.access_token;
        tokio::spawn(async move {
            match install(&service,&token).await {
                Ok(())=>println!("[B24] REST_APP_URI registration OK"),
                Err(e)=>eprintln!("[B24] REST_APP_URI registration not completed: {}",e.1),
            }
        });
    }
    let mut res=Json(json!({"ok":true,"user_id":uid})).into_response();
    let cookie=format!("__Secure-sbis_review_session={session}; Path=/sbis-review/; Max-Age=900; Secure; HttpOnly; SameSite=None; Partitioned");
    res.headers_mut().insert(header::SET_COOKIE,HeaderValue::from_str(&cookie).map_err(|_|denied())?);
    Ok(res)
}
fn review_cookie(h:&HeaderMap)->R<&str>{
    h.get_all(header::COOKIE).iter().filter_map(|v|v.to_str().ok())
        .flat_map(|v|v.split(';')).filter_map(|v|v.trim().split_once('='))
        .find(|(k,_)|*k=="__Secure-sbis_review_session").map(|(_,v)|v).ok_or_else(denied)
}
async fn cabinet(State(a):State<App>,Query(q):Query<HashMap<String,String>>,h:HeaderMap)->Response {
    match cabinet_page(&a,&q,&h).await {
        Ok(html)=>html.into_response(),
        Err(e)=>(e.0,page("СБИС — вход",&format!("<h1>Не удалось открыть кабинет</h1><p>{}</p><p><a href=\"{}\">Войти через Битрикс24</a></p>",esc(ru::api_error(e.1)),esc(&a.base)))).into_response(),
    }
}
async fn cabinet_page(a:&App,q:&HashMap<String,String>,h:&HeaderMap)->R<Html<String>> {
    let session=review_cookie(h)?;
    let uid=session_user(a,session).await?;
    if let Some(id)=q.get("review_id") {
        let id=Uuid::parse_str(id).map_err(|_|missing())?;
        let r=load_owned(a,id,uid).await?;
        review_trace("REVIEW_OPEN",&r.request_id,0);
        return Ok(edit_page(a,&r,session));
    }
    let rows=load_list(a).await?;
    let revision=live::list_revision(&rows);
    let mut html=format!("<h1>СБИС — ручная проверка</h1><p>Пользователь №{}. До 200 последних документов в каждой группе.</p>",uid);
    if a.app_code.get().is_none(){html.push_str("<p class=\"note\">Вход выполнен. Регистрация ссылок для уведомлений ещё не подтверждена. При ошибке обратитесь к администратору.</p>");}
    let active_count=rows.iter().filter(|r|needs_attention(&r.state)).count();
    html.push_str(&format!(r##"<nav style="margin:12px 0"><a class="btn" href="#active">К проверке ({})</a> <a class="btn" href="#history">История ({})</a></nav>"##,active_count,rows.len()-active_count));
    for (heading,active,anchor) in [("Требуют проверки или внимания",true,"active"),("Переданные и завершённые",false,"history")] {
        let group:Vec<_>=rows.iter().filter(|r|needs_attention(&r.state)==active).collect();
        html.push_str(&format!("<h2 id=\"{}\">{} ({})</h2>",anchor,heading,group.len()));
        if group.is_empty(){html.push_str("<p>Нет документов.</p>");}
        for r in group {
            let state=ru::state(&r.state);
            html.push_str(&format!("<section><b>{}</b> · {}",esc(&format!("{} {}",r.filename,r.title_suffix)),esc(state)));
            if matches!(r.state.as_str(),"OPEN"|"RECLASSIFY_PENDING") {
                html.push_str(&format!("<p>{}</p>",esc(ru::reason(&r.reason))));
            } else if let Some(err)=&r.final_error {
                html.push_str(&format!("<p>{}</p>",esc(final_reason(&r.state,err))));
            } else if needs_attention(&r.state) {
                html.push_str(&format!("<p>{}</p>",esc(outcome_message(&r.state))));
            }
            html.push_str(&format!("<p><small>{}</small></p><p><a href=\"{}cabinet?review_id={}\">Открыть документ</a>",esc(&r.job_id),esc(&a.base),r.id));
            if let Some(link)=crm_item_link(a,&r.state,r.resolved_entity_type_id,r.resolved_item_id) {
                html.push_str(" · "); html.push_str(&link);
            }
            html.push_str("</p></section>");
        }
    }
    html.insert_str(0,&live::markup(a,None,&revision,false,session));
    Ok(page("Общая очередь проверки",&html))
}
fn needs_attention(state:&str)->bool {
    matches!(state,"OPEN"|"RECLASSIFY_PENDING"|"VALIDATION_FAILED"|"REJECTED"|"RECONCILE"|"DRY_RUN")
}
fn crm_item_link(a:&App,state:&str,entity:Option<i64>,item:Option<i64>)->Option<String>{
    if !matches!(state,"DUPLICATE"|"CREATED"|"EXISTING"){return None}
    let entity=entity.or_else(||(state=="DUPLICATE").then_some(a.targets.contract as i64))?;
    let item=item.filter(|v|*v>0)?;
    let kind=if entity==a.targets.invoice as i64{"счёта"}else if entity==a.targets.contract as i64{"договора"}else{return None};
    Some(format!(r#"<a target="_blank" rel="noopener" href="https://{}/crm/type/{}/details/{}/">Карточка {} №{}</a>"#,esc(&a.portal),entity,item,kind,item))
}
fn outcome_message(state:&str)->&'static str {
    match state {
        "SUBMITTED"=>"Решение сохранено. Ожидается получение обработчиком.",
        "ACKNOWLEDGED"=>"Решение получено. Ожидается итог проверки и обработки. Страница обновится автоматически.",
        "CREATED"=>"Битрикс24 подтвердил создание карточки.",
        "EXISTING"=>"Найдена существующая карточка. Повторная карточка не создана.",
        "NOT_DOCUMENT"=>"Проверка завершена. Создание карточки счёта или договора не требуется.",
        "VALIDATION_FAILED"=>"Данные не прошли итоговую валидацию. Требуется исправление и повторное согласованное задание; карточка этим решением не создана.",
        "REJECTED"=>"Сервис создания отклонил запрос. Требуется проверка причины администратором.",
        "RECONCILE"=>"Результат создания не подтверждён. Необходимо сверить карточки и журнал обработки. Автоматический повтор заблокирован.",
        "DRY_RUN"=>"Сервис работал без записи в CRM. Карточка не создана.",
        _=>"Ожидается результат обработки.",
    }
}
fn final_reason<'a>(state:&str,raw:&'a str)->&'a str {
    if raw=="possible historical invoice with same number; review before adding" {
        return "В Битриксе уже есть счёт с таким номером. Новая карточка не создана.";
    }
    if raw.starts_with("invoice contract resolution: ") {
        return "Поиск договора завершился ошибкой до создания карточки.";
    }
    if raw=="stated contract not found for invoice parties and date" {
        return "Договор по номеру, дате и ИНН сторон не найден. Карточка не создана.";
    }
    let localized=ru::reason(raw);
    if localized==ru::UNKNOWN_REASON {
        if state=="RECONCILE" {"Не удалось подтвердить результат записи. Проверьте журнал Lisp и Битрикс24."}
        else {"Не удалось завершить обработку. Подробная причина сохранена в журнале Lisp."}
    }else{localized}
}
#[derive(sqlx::FromRow)]
struct ListRow {id:Uuid,job_id:String,reason:String,state:String,filename:String,title_suffix:String,version:i64,resolved_item_id:Option<i64>,resolved_entity_type_id:Option<i64>,final_error:Option<String>}
async fn load_list(a:&App)->R<Vec<ListRow>>{
    sqlx::query_as("WITH active AS (SELECT id,job_id,reason,state,filename,title_suffix,version,resolved_item_id,resolved_entity_type_id,final_error,created_at FROM reviews WHERE state IN ('OPEN','RECLASSIFY_PENDING','VALIDATION_FAILED','REJECTED','RECONCILE','DRY_RUN') ORDER BY created_at DESC,id DESC LIMIT 200), completed AS (SELECT id,job_id,reason,state,filename,title_suffix,version,resolved_item_id,resolved_entity_type_id,final_error,created_at FROM reviews WHERE state NOT IN ('OPEN','RECLASSIFY_PENDING','VALIDATION_FAILED','REJECTED','RECONCILE','DRY_RUN') ORDER BY created_at DESC,id DESC LIMIT 200) SELECT id,job_id,reason,state,filename,title_suffix,version,resolved_item_id,resolved_entity_type_id,final_error FROM (SELECT * FROM active UNION ALL SELECT * FROM completed) AS grouped ORDER BY (state IN ('OPEN','RECLASSIFY_PENDING','VALIDATION_FAILED','REJECTED','RECONCILE','DRY_RUN')) DESC,created_at DESC,id DESC")
    .fetch_all(&a.db).await.map_err(db_err)
}
#[derive(sqlx::FromRow)]
struct Review {id:Uuid,job_id:String,request_id:String,source_revision:i64,document_type:String,effective_type:String,reclass_error:Option<String>,resolved_item_id:Option<i64>,resolved_entity_type_id:Option<i64>,final_error:Option<String>,original_sha256:String,reason:String,filename:String,title_suffix:String,initial_fields:Value,corrected_fields:Option<Value>,state:String,version:i64}
async fn load_owned(a:&App,id:Uuid,uid:i64)->R<Review>{require_reviewer(a,uid)?;sqlx::query_as("SELECT id,job_id,request_id,source_revision,document_type,COALESCE(selected_type,document_type) AS effective_type,reclass_error,resolved_item_id,resolved_entity_type_id,final_error,original_sha256,reason,filename,title_suffix,initial_fields,corrected_fields,state,version FROM reviews WHERE id=$1").bind(id).fetch_optional(&a.db).await.map_err(db_err)?.ok_or_else(missing)}
async fn make_session(a:&App,uid:i64)->R<String>{
    let t=format!("{}{}",Uuid::new_v4().simple(),Uuid::new_v4().simple());
    sqlx::query("INSERT INTO sessions(token_hash,user_id,expires_at) VALUES($1,$2,now()+interval '15 minutes')").bind(digest(t.as_bytes())).bind(uid).execute(&a.db).await.map_err(db_err)?;Ok(t)
}
async fn session_user(a:&App,t:&str)->R<i64>{if t.len()!=64{return Err(denied())} session_user_hash(a,&digest(t.as_bytes())).await}
async fn session_user_hash(a:&App,hash:&str)->R<i64>{let uid:i64=sqlx::query_scalar("SELECT user_id FROM sessions WHERE token_hash=$1 AND expires_at>now()").bind(hash).fetch_optional(&a.db).await.map_err(db_err)?.ok_or_else(denied)?;require_reviewer(a,uid)?;Ok(uid)}
fn page(title:&str,body:&str)->Html<String>{Html(format!(r#"<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{}</title><style>body{{margin:20px auto;padding:0 20px;max-width:1100px;background:#f3f6fa;font:15px system-ui;color:#17283b}}h1{{font-size:24px}}section,form.card{{background:white;border:1px solid #d7dfe9;border-radius:12px;padding:18px;margin:12px 0}}.fields{{display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:14px}}label{{display:block;font-size:13px;font-weight:600}}input,textarea,select{{display:block;width:100%;box-sizing:border-box;padding:9px;margin-top:5px;border:1px solid #bbc6d4;border-radius:6px;font:inherit}}button,a.btn{{display:inline-block;background:#1765a6;color:white;border:0;border-radius:7px;padding:10px 16px;font:inherit;cursor:pointer;text-decoration:none}}small{{overflow-wrap:anywhere;color:#556}}.note{{border-left:4px solid #d39130;background:#fff8e9;padding:12px}}a{{color:#1765a6}}pre{{white-space:pre-wrap;overflow-wrap:anywhere}}</style></head><body>{}</body></html>"#,esc(title),body))}
fn edit_page(a:&App,r:&Review,s:&str)->Html<String>{
    let mut b=format!(r#"<h1>{}</h1><small>{}</small><p>Статус: <b>{}</b> · Тип: {}</p><p class="note">Первоначальная причина проверки: {}</p><form method="post" target="_blank" action="{}document/{}"><input type="hidden" name="session" value="{}"><button name="mode" value="preview">Открыть оригинал</button> <button name="mode" value="download">Скачать оригинал</button></form>"#,esc(&format!("{} {}",r.filename,r.title_suffix)),esc(&r.job_id),esc(ru::state(&r.state)),esc(label_kind(&r.effective_type)),esc(ru::reason(&r.reason)),esc(&a.base),r.id,esc(s));
    b.insert_str(0,&format!(r#"<nav style="margin-bottom:16px"><a class="btn" href="{}cabinet">← К списку документов</a></nav>"#,esc(&a.base)));
    b.push_str(&live::markup(a,Some(r.id),&live::document_revision(r.version,&r.state),r.state=="OPEN",s));
    if ru::reason(&r.reason)==ru::UNKNOWN_REASON {
        b.push_str(&format!("<details><summary>Технические сведения об ошибке</summary><pre>{}</pre></details>",esc(&r.reason)));
    }
    if r.state=="DUPLICATE" {
        if let Some(item)=r.resolved_item_id {
            b.push_str(&format!(r#"<section><h2>Договор уже создан</h2><p>Этот экземпляр исключён из ручной проверки. Повторная карточка не создавалась.</p><a class="btn" target="_blank" rel="noopener" href="https://{}/crm/type/{}/details/{}/">Открыть договор №{}</a></section>"#,esc(&a.portal),a.targets.contract,item,item));
        }else{b.push_str("<section>Повторный документ. Проверьте журнал.</section>");}
        return page("Договор уже создан",&b)
    }
    if r.state=="RECLASSIFY_PENDING"{
        b.push_str(r#"<section role="status"><h2>Распознаём документ…</h2><p>Форма обновится автоматически после получения результата.</p></section>"#);
        return page("Повторное распознавание",&b)
    }
    if r.state!="OPEN" {
        b.push_str(&format!("<section role=\"status\"><h2>{}</h2><p>{}</p>",esc(ru::state(&r.state)),esc(outcome_message(&r.state))));
        if let Some(link)=crm_item_link(a,&r.state,r.resolved_entity_type_id,r.resolved_item_id) {b.push_str(&link);}
        if let Some(err)=&r.final_error {b.push_str(&format!("<p class=\"note\">{}</p>",esc(final_reason(&r.state,err))));}
        let normal_retry = final_result::can_retry_create(&r.state,&r.effective_type,r.final_error.as_deref());
        let force_retry = a.targets.invoice == 1084
            && final_result::can_force_create(&r.state,&r.effective_type,r.final_error.as_deref());
        if r.document_type == "invoice" && r.resolved_item_id.is_none() && (normal_retry || force_retry) {
            b.push_str(&format!(r#"<form class="card" method="post" action="{}retry-create/{}"><input type="hidden" name="session" value="{}"><input type="hidden" name="version" value="{}"><p>Будут отправлены уже подтверждённые реквизиты.</p>"#,esc(&a.base),r.id,esc(s),r.version));
            if force_retry {
                let required = if normal_retry { "" } else { " required" };
                b.push_str(&format!(r#"<p><label><input type="checkbox" name="force_create" value="yes" style="display:inline;width:auto" aria-describedby="force-create-help"{required}> Форсированно создать счёт</label><small id="force-create-help">Создание может добавить второй счёт с тем же номером в боевую воронку.</small></p>"#));
            }
            b.push_str("<button>Повторить создание карточки</button></form>");
        }
        if crm_kind(&r.effective_type) {
            if let Some(fields)=&r.corrected_fields {
                b.push_str("<details><summary>Подтверждённые реквизиты</summary><dl>");
                for (key,label) in field_list(&r.effective_type) {
                    let value=scalar(&fields[*key]);
                    let value=if *key=="vat_code" {vat_label(&value).unwrap_or("Не подтверждён").to_owned()}else{value};
                    if !value.is_empty(){b.push_str(&format!("<dt>{}</dt><dd>{}</dd>",esc(label),esc(&value)));}
                }
                b.push_str("</dl></details>");
            }
        }
        b.push_str("</section>");
        return page(label_kind(&r.effective_type),&b)
    }
    if let Some(err)=&r.reclass_error {
        b.push_str(&format!("<p class=\"note\">{} Проверьте оригинал и заполните недостающие поля либо повторите распознавание.</p>",esc(ru::reason(err))));
        if ru::reason(err)==ru::UNKNOWN_REASON {
            b.push_str(&format!("<details><summary>Технические сведения о распознавании</summary><pre>{}</pre></details>",esc(err)));
        }
    }
    b.push_str(&format!(r#"<form class="card" method="post" action="{}reclassify/{}"><input type="hidden" name="session" value="{}"><input type="hidden" name="version" value="{}"><label>Тип документа <select name="document_type">"#,esc(&a.base),r.id,esc(s),r.version));
    for kind in ["invoice","contract","supplement","specification","act","upd","vat_invoice","other"] {
        b.push_str(&format!(r#"<option value="{}" {}>{}</option>"#,kind,if kind==r.effective_type.as_str(){"selected"}else{""},label_kind(kind)));
    }
    b.push_str(r#"</select></label><p>Для счёта или договора — распознать выбранный тип на исходном файле. Для акта, УПД или прочего — зафиксировать, что карточка счёта/договора не нужна.</p><button>Применить тип</button></form>"#);
    b.push_str(&format!(r#"<form class="card" method="post" action="{}submit/{}"><input type="hidden" name="session" value="{}"><input type="hidden" name="version" value="{}"><div class="fields">"#,esc(&a.base),r.id,esc(s),r.version));
    for (key,label) in field_list(&r.effective_type) {
        let val=scalar(&r.initial_fields[*key]);
        if *key=="vat_code" {
            b.push_str(r#"<label>НДС<select name="vat_code"><option value="">Не выбрано</option>"#);
            for (code,caption) in VAT_OPTIONS {
                b.push_str(&format!(r#"<option value="{}"{}>{}</option>"#,esc(code),if val==*code{" selected"}else{""},esc(caption)));
            }
            b.push_str("</select></label>");
        }else{
            b.push_str(&format!(r#"<label>{}<input name="{}" value="{}" maxlength="4000"></label>"#,esc(label),key,esc(&val)));
        }
    }
    b.push_str(r#"</div><p><label>Комментарий к проверке<textarea name="comment" required maxlength="2000" rows="3"></textarea></label></p><p>Исправленные данные передаются на повторную валидацию.</p><button name="decision" value="CONFIRMED">Подтвердить и передать на проверку</button></form>"#);page(label_kind(&r.effective_type),&b)
}
async fn reclassify(State(a):State<App>,Path(id):Path<Uuid>,Form(f):Form<HashMap<String,String>>)->R<axum::response::Redirect>{
    let started=std::time::Instant::now();
    let uid=session_user(&a,required(&f,"session")?).await?;
    let r=load_owned(&a,id,uid).await?;
    let version=required(&f,"version")?.parse::<i64>().map_err(|_|bad("version_invalid"))?;
    if r.state!="OPEN"||r.version!=version{return Err(conflict())}
    let target=required(&f,"document_type")?;
    if !crm_kind(target)&&!other_kind(target){return Err(bad("unknown_document_type"))}
    // Immutable request stays intact; each change of type is versioned.
    let new_version=version.checked_add(1).ok_or_else(conflict)?;
    let reject=other_kind(target);
    let event_id=if reject{format!("{}--decision",r.request_id)}else{format!("{}--reclassify-{}",r.request_id,new_version)};
    let fields=json!({"document_type":target,"version":new_version});
    let mut tx=a.db.begin().await.map_err(db_err)?;
    let n=if reject{
      sqlx::query("UPDATE reviews SET corrected_fields=$1,comment=$2,editor_user_id=$3,version=$4,state='SUBMITTED',submitted_at=now(),selected_type=($1::jsonb->>'document_type') WHERE id=$5 AND version=$6 AND state='OPEN'")
        .bind(&fields).bind(format!("Классификация: {}",label_kind(target))).bind(uid).bind(new_version).bind(id).bind(version).execute(&mut *tx).await.map_err(db_err)?.rows_affected()
    }else{
      sqlx::query("UPDATE reviews SET selected_type=$1,reclass_event_id=$2,reclass_error=NULL,version=$3,state='RECLASSIFY_PENDING' WHERE id=$4 AND version=$5 AND state='OPEN'")
        .bind(target).bind(&event_id).bind(new_version).bind(id).bind(version).execute(&mut *tx).await.map_err(db_err)?.rows_affected()
    };
    if n!=1{return Err(conflict())}
    let e=wire::ReviewEvent{request_id:r.request_id.clone(),event_id,kind:(if reject{"DECISION"}else{"RECLASSIFY"}).into(),review_id:id.to_string(),job_id:r.job_id,source_revision:r.source_revision as u64,source_sha256:r.original_sha256,document_type:r.document_type,editor_user_id:uid as u64,corrected_fields_json:fields.to_string(),comment:format!("Классификация: {}",label_kind(target)),url:link(&a,id)?,decision:(if reject{"NOT_DOCUMENT"}else{"RECLASSIFY"}).into()};
    broker::enqueue(&mut tx,&e).await.map_err(db_err)?;tx.commit().await.map_err(db_err)?;
    review_trace("REVIEW_CLASSIFY_COMMIT",&e.event_id,started.elapsed().as_millis());
    live::changed(&a,id);
    Ok(axum::response::Redirect::to(&format!("{}cabinet?review_id={}",a.base,id)))
}
fn digits(s:&str,n:usize)->bool{s.len()==n && s.bytes().all(|c|c.is_ascii_digit())}
fn account_checksum(bik:&str,acc:&str,corr:bool)->bool{
    if !digits(bik,9)||!digits(acc,20){return false}
    let prefix=if corr{format!("0{}",&bik[4..6])}else{bik[6..9].to_string()};
    format!("{}{}",prefix,acc).bytes().enumerate().map(|(i,c)|u32::from(c-b'0')*[7,1,3][i%3]).sum::<u32>()%10==0
}
fn validate_invoice(v:&Value)->R<()> {
    if vat_label(strv(v,"vat_code")).is_none(){return Err(bad("vat_required"))}
    if strv(v,"invoice_number").trim().is_empty(){return Err(bad("invoice_number_required"))}
    if NaiveDate::parse_from_str(strv(v,"invoice_date"),"%Y-%m-%d").is_err(){return Err(bad("invoice_date_invalid"))}
    if v["amount_kopecks"].as_i64().unwrap_or(0)<=0{return Err(bad("amount_invalid"))}
    if strv(v,"currency")!="RUB"{return Err(bad("currency_not_supported"))}
    for k in ["supplier_inn","payer_inn"]{let s=strv(v,k);if !inn_valid(s){return Err(bad("inn_invalid"))}}
    if strv(v,"supplier_inn")==strv(v,"payer_inn"){return Err(bad("same_parties"))}
    let bik=strv(v,"supplier_bik");let acc=strv(v,"supplier_account");let corr=strv(v,"supplier_corr_account");let eks=strv(v,"treasury_eks");
    if strv(v,"supplier_bank").trim().is_empty()||strv(v,"supplier_bank").trim().ends_with(" г.")||strv(v,"supplier_bank").trim().ends_with(" по")||!digits(bik,9)||!digits(acc,20){return Err(bad("bank_fields_required"))}
    if acc.starts_with("03") { // Treasury accounts require EKS; final domain validation is downstream.
        if !digits(eks,20)||!corr.is_empty(){return Err(bad("treasury_fields_invalid"))}
    }else if !account_checksum(bik,acc,false)||!account_checksum(bik,corr,true)||!eks.is_empty(){return Err(bad("bank_checksum_invalid"))}
    Ok(())
}
fn inn_valid(s:&str)->bool {
    if !(digits(s,10)||digits(s,12)){return false}
    let d:Vec<u32>=s.bytes().map(|b|u32::from(b-b'0')).collect();
    let c=|w:&[u32]|d.iter().zip(w).map(|(x,y)|x*y).sum::<u32>()%11%10;
    if d.len()==10 {d[9]==c(&[2,4,10,3,5,9,4,6,8])}else{d[10]==c(&[7,2,4,10,3,5,9,4,6,8])&&d[11]==c(&[3,7,2,4,10,3,5,9,4,6,8])}
}
fn validate_fields(v:&Value)->R<()> {
    let k=strv(v,"document_type");
    if k=="invoice" {return validate_invoice(v)}
    if !is_contract(k){return Err(bad("unknown_document_type"))}
    for key in ["own_number","our_name","counterparty_name"]{if strv(v,key).trim().is_empty(){return Err(bad("contract_required_field"))}}
    for key in ["our_inn","counterparty_inn"]{if !inn_valid(strv(v,key)){return Err(bad("inn_invalid"))}}
    if strv(v,"our_inn")==strv(v,"counterparty_inn"){return Err(bad("same_parties"))}
    for key in ["own_date","base_date","valid_from","valid_to"] {let x=strv(v,key);if (key=="own_date"||!x.is_empty())&&NaiveDate::parse_from_str(x,"%Y-%m-%d").is_err(){return Err(bad("date_invalid"))}}
    if k!="contract"&&strv(v,"base_number").trim().is_empty(){return Err(bad("base_number_required"))}
    if !strv(v,"valid_from").is_empty()&&!strv(v,"valid_to").is_empty()&&strv(v,"valid_from")>strv(v,"valid_to"){return Err(bad("date_range_invalid"))}
    let raw=strv(v,"amount_rub");if !raw.is_empty(){let raw=raw.replace(',',".");let mut it=raw.split('.');let whole=it.next().unwrap_or("");let frac=it.next().unwrap_or("");if whole.is_empty()||whole.len()>15||!whole.bytes().all(|b|b.is_ascii_digit())||(raw.contains('.')&&frac.is_empty())||frac.len()>2||!frac.bytes().all(|b|b.is_ascii_digit())||it.next().is_some()||strv(v,"currency")!="RUB"{return Err(bad("contract_amount_invalid"))}}
    Ok(())
}
async fn submit(State(a):State<App>,Path(id):Path<Uuid>,Form(f):Form<HashMap<String,String>>)->R<axum::response::Redirect>{
    let started=std::time::Instant::now();let uid=session_user(&a,required(&f,"session")?).await?;let r=load_owned(&a,id,uid).await?;
    let version=required(&f,"version")?.parse::<i64>().map_err(|_|bad("version_invalid"))?;
    if r.state!="OPEN"||r.version!=version{return Err(conflict())}
    let comment=required(&f,"comment")?.trim();if comment.is_empty()||comment.chars().count()>2000{return Err(bad("comment_required"))}
    let decision=f.get("decision").map(String::as_str).unwrap_or("CONFIRMED");
    if !matches!(decision,"CONFIRMED"|"NOT_DOCUMENT"){return Err(bad("decision_invalid"))}
    let mut corrected=json!({});
    if decision=="CONFIRMED" {
    for (key,_) in field_list(&r.effective_type) {let s=f.get(*key).ok_or_else(||bad("missing_field"))?.trim();if s.chars().count()>4000{return Err(bad("field_too_long"))}
        corrected[*key]=if *key=="amount_kopecks" {json!(s.parse::<i64>().map_err(|_|bad("amount_invalid"))?)}else if s.is_empty(){Value::Null}else{json!(s)};
    }
    if !crm_kind(&r.effective_type){return Err(bad("unknown_document_type"))}
    corrected["document_type"]=json!(&r.effective_type);validate_fields(&corrected)?;
    }
    let mut tx=a.db.begin().await.map_err(db_err)?;
    let n=sqlx::query("UPDATE reviews SET corrected_fields=$1,comment=$2,editor_user_id=$3,version=version+1,state='SUBMITTED',submitted_at=now() WHERE id=$4 AND version=$5 AND state='OPEN'")
        .bind(&corrected).bind(comment).bind(uid).bind(id).bind(version).execute(&mut *tx).await.map_err(db_err)?.rows_affected();if n!=1{return Err(conflict())}
    let event=wire::ReviewEvent{request_id:r.request_id.clone(),event_id:format!("{}--decision",r.request_id),kind:"DECISION".into(),review_id:id.to_string(),job_id:r.job_id.clone(),source_revision:r.source_revision as u64,source_sha256:r.original_sha256.clone(),document_type:r.document_type.clone(),editor_user_id:uid as u64,corrected_fields_json:corrected.to_string(),comment:comment.into(),url:link(&a,id)?,decision:decision.into()};
    broker::enqueue(&mut tx,&event).await.map_err(db_err)?;tx.commit().await.map_err(db_err)?;review_trace("REVIEW_DECISION_COMMIT",&event.request_id,started.elapsed().as_millis());
    live::changed(&a,id);
    Ok(axum::response::Redirect::to(&format!("{}cabinet?review_id={}",a.base,id)))
}
fn document_disposition(filename:&str,inline:bool)->String{
    // Never allow header injection, path traversal or invalid header bytes.
    let leaf=filename.rsplit(|c|c=='/'||c=='\\').next().unwrap_or("original");
    let clean:String=leaf.chars().filter(|c|!c.is_control()).collect();
    let clean=if clean.is_empty(){"original"}else{clean.as_str()};
    let ascii:String=clean.chars().map(|c|if c.is_ascii_alphanumeric()||matches!(c,'.'|'-'|'_'|' '){c}else{'_'}).collect();
    let mut encoded=String::new();
    for b in clean.bytes(){if b.is_ascii_alphanumeric()||matches!(b,b'-'|b'_'|b'.'|b'~'){encoded.push(b as char)}else{encoded.push_str(&format!("%{:02X}",b));}}
    format!("{}; filename=\"{}\"; filename*=UTF-8''{}",if inline{"inline"}else{"attachment"},ascii,encoded)
}
async fn document(State(a):State<App>,Path(id):Path<Uuid>,Form(f):Form<HashMap<String,String>>)->R<Response>{
    let started=std::time::Instant::now();
    let uid=session_user(&a,required(&f,"session")?).await?;require_reviewer(&a,uid)?;
    let (filename,bytes,request_id,sha):(String,Vec<u8>,String,String)=sqlx::query_as("SELECT filename,original,request_id,original_sha256 FROM reviews WHERE id=$1").bind(id).fetch_optional(&a.db).await.map_err(db_err)?.ok_or_else(missing)?;
    if digest(&bytes)!=sha{return Err(conflict())}
    let mode=f.get("mode").map(String::as_str).unwrap_or("preview");
    if !matches!(mode,"preview"|"download"){return Err(bad("invalid_file_mode"))}
    let pdf=filename.to_ascii_lowercase().ends_with(".pdf")&&bytes.starts_with(b"%PDF-");
    let inline=pdf&&mode=="preview";
    let size=bytes.len();
    let disposition=document_disposition(&filename,inline);
    let mut res=Response::new(Body::from(bytes));
    let h=res.headers_mut();
    h.insert(header::CONTENT_TYPE,HeaderValue::from_static(if inline{"application/pdf"}else{"application/octet-stream"}));
    h.insert(header::CONTENT_LENGTH,HeaderValue::from_str(&size.to_string()).map_err(|_|bad("file_size"))?);
    h.insert(header::CONTENT_DISPOSITION,HeaderValue::from_str(&disposition).map_err(|_|bad("filename_invalid"))?);
    h.insert(header::CACHE_CONTROL,HeaderValue::from_static("private, no-store"));
    h.insert(header::X_CONTENT_TYPE_OPTIONS,HeaderValue::from_static("nosniff"));
    review_trace(if inline{"REVIEW_FILE_PREVIEW"}else{"REVIEW_FILE_DOWNLOAD"},&request_id,started.elapsed().as_millis());
    Ok(res)
}
async fn notify(a:&App,id:Uuid,uid:i64)->R<()> {
    let hook=a.webhook.as_ref().ok_or_else(remote)?;
    let kind:String=sqlx::query_scalar("SELECT document_type FROM reviews WHERE id=$1").bind(id).fetch_one(&a.db).await.map_err(db_err)?;
    let url=link(a,id)?;
    let params=json!({"USER_ID":uid,"TYPE":"SYSTEM","MESSAGE":format!("СБИС: {} требует ручной проверки. [URL={}]Открыть документ[/URL]",label_kind(&kind),url),"TAG":format!("sbis-review-{}",id),"CLIENT_ID":"sbis-review"});
    let endpoint=hook.join("im.notify.json").map_err(|_|remote())?;
    let v=a.http.post(endpoint).json(&params).send().await.map_err(|_|remote())?.json::<Value>().await.map_err(|_|remote())?;
    let result=rest_result(v)?;if result.as_i64().unwrap_or(0)>0||result.as_str().and_then(|s|s.parse::<i64>().ok()).unwrap_or(0)>0{Ok(())}else{Err(remote())}
}
async fn worker_once(a:&App)->R<()> {
    sqlx::query("DELETE FROM sessions WHERE expires_at<now()").execute(&a.db).await.map_err(db_err)?;
    if !a.notify_enabled || a.app_code.get().is_none(){return Ok(())}
    let ids:Vec<i64>=a.review_users.iter().copied().collect();
    let jobs=notifications::pending(&a.db,&ids).await.map_err(db_err)?;
    for (id,uid) in jobs {
        let start=std::time::Instant::now();let ok=notify(a,id,uid).await.is_ok();review_trace(if ok{"REVIEW_NOTIFY_OK"}else{"REVIEW_NOTIFY_ERROR"},&id.to_string(),start.elapsed().as_millis());
        if ok{sqlx::query("UPDATE review_notifications SET state='SENT',attempts=attempts+1 WHERE review_id=$1 AND user_id=$2").bind(id).bind(uid).execute(&a.db).await.map_err(db_err)?;}
        else{sqlx::query("UPDATE review_notifications SET attempts=attempts+1,state=CASE WHEN attempts+1>=10 THEN 'FAILED' ELSE 'PENDING' END,next_at=now()+interval '5 minutes' WHERE review_id=$1 AND user_id=$2").bind(id).bind(uid).execute(&a.db).await.map_err(db_err)?;}
    }Ok(())
}
async fn health(State(a):State<App>)->R<Json<Value>>{let _:i32=sqlx::query_scalar("SELECT 1").fetch_one(&a.db).await.map_err(db_err)?;Ok(Json(json!({"status":"ok","service":"sbis-review-service","version":env!("CARGO_PKG_VERSION"),"notifications_enabled":a.notify_enabled})))}
async fn install_js()->Response{([(header::CONTENT_TYPE,"application/javascript; charset=utf-8")],"BX24.init(function(){ BX24.installFinish(); });").into_response()}
#[tokio::main]
async fn main()->anyhow::Result<()> {
    let transport=broker::Config::load()?;
    let targets=transport.targets;
    let portal=env::var("B24_PORTAL")?;let base=env::var("PUBLIC_BASE_URL")?;
    let portal_url=reqwest::Url::parse(&format!("https://{portal}/"))?;
    anyhow::ensure!(portal_url.host_str()==Some(portal.as_str()) && portal_url.path()=="/"
        && portal_url.username().is_empty() && portal_url.password().is_none()
        && portal_url.port().is_none() && portal_url.query().is_none() && portal_url.fragment().is_none(),"invalid B24_PORTAL");
    let base_url=reqwest::Url::parse(&base)?;
    anyhow::ensure!(base_url.scheme()=="https" && base_url.host_str().is_some()
        && base_url.username().is_empty() && base_url.password().is_none()
        && base_url.query().is_none() && base_url.fragment().is_none()
        && base_url.path().ends_with('/') && base_url.as_str()==base,"invalid PUBLIC_BASE_URL");
    let review_users=Arc::new(parse_review_users(&env::var("REVIEW_USER_IDS")?)?);
    let silent_setting=match env::var("NOTIFY_SILENT_MODE"){
        Ok(value)=>Some(value),
        Err(env::VarError::NotPresent)=>None,
        Err(e)=>return Err(e.into()),
    };
    let notification_mode=notifications::Mode::from_flags(
        env::var("NOTIFY_ENABLED").ok().as_deref()==Some("YES"),silent_setting.as_deref())?;
    let notify_enabled=notification_mode.sends();
    let raw=env::var("B24_WEBHOOK").unwrap_or_default();
    let webhook=if raw.trim().is_empty(){None}else{Some(webhook_url(raw.trim(),&portal).ok_or_else(||anyhow::anyhow!("B24_WEBHOOK must be an HTTPS webhook base URL for the configured portal"))?)};
    anyhow::ensure!(!notify_enabled||webhook.is_some(),"B24_WEBHOOK required when notifications enabled");
    let db=PgPoolOptions::new().max_connections(8).connect(&env::var("DATABASE_URL")?).await?;
    sqlx::raw_sql(include_str!("schema.sql")).execute(&db).await?;
    sqlx::raw_sql(include_str!("create_retry.sql")).execute(&db).await?;
    transport.bind_database(&db).await?;
    let _:Option<String>=sqlx::query_scalar("SELECT request_id FROM reviews LIMIT 1").fetch_optional(&db).await?; // refuse legacy v0.1 schema
    let app_code=Arc::new(OnceLock::new());
    if let Some(code)=sqlx::query_scalar::<_,String>("SELECT app_code FROM b24_app WHERE singleton=true").fetch_optional(&db).await?{
        anyhow::ensure!(valid_app_code(&code),"stored app code invalid");let _=app_code.set(code);
    }
    let configured_ids:Vec<i64>=review_users.iter().copied().collect();
    // REVIEW_USER_IDS remains the authorization list, even in silent mode.
    // Suppress delivery and reset notification activation epochs before any
    // AMQP registration can create new jobs.
    notifications::sync_mode(&db,&configured_ids,notification_mode).await?;
    println!("[REVIEW NOTIFICATIONS] roster synchronized; mode={}; {} authorized reviewers; sending={}; {}",
        notification_mode.label(),configured_ids.len(),notify_enabled,
        if notification_mode==notifications::Mode::Silent {"no notification jobs; no backfill on exit"}else{"new reviews only"});
    let (live_changes,_)=tokio::sync::broadcast::channel(256);
    let a=App{targets,live_changes,live_tickets:Arc::new(Mutex::new(live::Tickets::default())),live_slots:Arc::new(tokio::sync::Semaphore::new(128)),live_auth_slots:Arc::new(tokio::sync::Semaphore::new(16)),db,http:reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).timeout(Duration::from_secs(20)).build()?,portal,base,app_code,webhook,notify_enabled,review_users,install_lock:Arc::new(Mutex::new(()))};
    let aw=a.clone();tokio::spawn(async move{loop{if worker_once(&aw).await.is_err(){eprintln!("notification worker operation failed")}tokio::time::sleep(Duration::from_secs(30)).await;}});
    broker::start(a.clone(),transport)?;
    let router=Router::new().route("/",get(app_get).post(app_post)).route("/health",get(health)).route("/install.js",get(install_js)).route("/assets/review-index.js",get(index_js)).route("/assets/review-live.js",get(live::script)).route("/live",get(live::upgrade)).route("/live/ticket",post(live::issue_ticket)).route("/live/session",get(live::session_status)).route("/auth/bitrix",post(auth_post)).route("/cabinet",get(cabinet))
        .route("/submit/{id}",post(submit)).route("/retry-create/{id}",post(final_result::retry_create)).route("/reclassify/{id}",post(reclassify)).route("/document/{id}",post(document)).layer(DefaultBodyLimit::max(1024*1024))
        .layer(middleware::from_fn_with_state(a.clone(),headers)).with_state(a);
    let listen:std::net::SocketAddr=env::var("REVIEW_LISTEN_ADDR").unwrap_or_else(|_|"127.0.0.1:8091".into()).parse()?;anyhow::ensure!(listen.ip().is_loopback() && listen.port()>0,"Review listener must be loopback");let listener=tokio::net::TcpListener::bind(listen).await?;println!("sbis-review-service listening on {listen}");axum::serve(listener,router).await?;Ok(())
}
#[cfg(test)]mod tests{use super::*;
 #[test]fn file_disposition_utf8(){let h=document_disposition("65-26 ИП Дудина.pdf",false);assert!(h.starts_with("attachment;"));assert!(h.contains("filename*=UTF-8''65-26%20%D0%98%D0%9F"));assert!(h.ends_with(".pdf"));assert!(!document_disposition("../a\r\n.pdf",true).contains('\r'));}
 #[test]fn all_kinds(){for k in ["invoice","contract","supplement","specification"]{assert!(crm_kind(k));assert!(!other_kind(k));}for k in ["act","upd","vat_invoice","other"]{assert!(other_kind(k));assert!(!crm_kind(k));}}
 #[test]fn reviewer_ids_fail_closed(){assert_eq!(parse_review_users("336, 516,336").unwrap().into_iter().collect::<Vec<_>>(),vec![336,516]);for s in ["","0","-1","336,","foo"]{assert!(parse_review_users(s).is_err());}}
    #[test]fn basic_webhook_url(){let p="relits.bitrix24.ru";let u=webhook_url("https://relits.bitrix24.ru/rest/516/CHANGE_ME",p).unwrap();assert_eq!(u.join("im.notify.json").unwrap().as_str(),"https://relits.bitrix24.ru/rest/516/CHANGE_ME/im.notify.json");for invalid in ["http://relits.bitrix24.ru/rest/516/CHANGE_ME/","https://evil.example/rest/516/CHANGE_ME/","https://relits.bitrix24.ru/rest/516/CHANGE_ME/im.notify","https://relits.bitrix24.ru/rest/516/CHANGE_ME/?a=b","https://x@relits.bitrix24.ru/rest/516/CHANGE_ME/"]{assert!(webhook_url(invalid,p).is_none());}assert!(valid_app_code("local.1234.5678"));assert!(!valid_app_code("local../x"));}
    #[test]fn basic_bank_checksum(){assert!(account_checksum("044525411","40702810606470000072",false));assert!(account_checksum("044525411","30101810145250000411",true));assert!(!account_checksum("044525411","40702810606470000073",false));}
    #[test]fn basic_contract(){let mut v=json!({"document_type":"contract","own_number":"D-1","own_date":"2026-12-14","our_name":"A","our_inn":"3000011270","counterparty_name":"B","counterparty_inn":"3015115916","amount_rub":null,"valid_to":null});assert!(validate_fields(&v).is_ok());v["document_type"]=json!("supplement");assert!(validate_fields(&v).is_err());v["base_number"]=json!("BASE");assert!(validate_fields(&v).is_ok());}
    #[test]fn basic_escape(){assert_eq!(esc("<\"'&>"),"&lt;&quot;&#39;&amp;&gt;");}
    #[test]fn vat_enum_choices(){
        assert_eq!(vat_label("0%"),Some("0 %"));
        assert_eq!(vat_label("exempt"),Some("Без НДС"));
        for code in ["5%","7%","10%","20%","22%"]{assert!(vat_label(code).is_some());}
        assert_eq!(vat_label("mixed"),Some("Смешанный"));
        for code in ["","18%","0","Без НДС"]{assert!(vat_label(code).is_none());}
    }
    #[test]fn basic_input(){let mut v=json!({"document_type":"invoice","invoice_number":"122-АЛ","invoice_date":"2026-12-09","amount_kopecks":29934000,"currency":"RUB","vat_code":"22%","supplier_inn":"3015115916","payer_inn":"3000011270","supplier_bank":"ВТБ","supplier_bik":"044525411","supplier_account":"40702810606470000072","supplier_corr_account":"30101810145250000411"});assert!(validate_fields(&v).is_ok());v["vat_code"]=json!("mixed");assert!(validate_fields(&v).is_ok());v["invoice_date"]=json!("2026-02-31");assert!(validate_fields(&v).is_err());}
}
