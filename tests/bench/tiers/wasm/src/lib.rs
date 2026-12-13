//! Same rows, keys, objects and operations as tests/bench/svc/data.ts.
//! MODE/STORES are build-time case selectors. CS_IDX is an invocation query so
//! the harness can deploy identical logic under independently isolated services.
mod bindings { wit_bindgen::generate!({path:"wit", world:"guest"}); }
use bindings::std::host::{blob,kv,sql};
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::sync::atomic::{AtomicBool,AtomicU64,Ordering};
use wasip2::exports::http::incoming_handler::Guest;
use wasip2::http::types::{Fields,IncomingRequest,OutgoingBody,OutgoingResponse,ResponseOutparam};
static SCHEMA:AtomicBool=AtomicBool::new(false);
static RNG:AtomicU64=AtomicU64::new(0);
const MODE:&str=match option_env!("MODE"){Some(x)=>x,None=>"cs"};
const STORES:&str=match option_env!("STORES"){Some(x)=>x,None=>""};
struct Component;
wasip2::http::proxy::export!(Component);
fn rnd(n:u64)->u64 {
    let mut x=RNG.load(Ordering::Relaxed);
    if x==0 { let t=wasip2::clocks::wall_clock::now(); x=t.seconds.wrapping_mul(1_000_000_000)+t.nanoseconds as u64; }
    x^=x<<13; x^=x>>7; x^=x<<17; RNG.store(x,Ordering::Relaxed); x%n
}
fn bytes(n:usize)->Vec<u8>{(0..n).map(|_|rnd(256) as u8).collect()}
fn size(n:u64)->usize{(4096+(n*2654435761)%(60*1024+1)) as usize}
fn int(n:u64)->sql::SqlValue{sql::SqlValue::Integer(n as i64)}
fn text(s:String)->sql::SqlValue{sql::SqlValue::Text(s)}
fn stmt(s:&str,args:Vec<sql::SqlValue>)->sql::Statement{sql::Statement{sql:s.into(),args}}
fn exec(s:&str,args:Vec<sql::SqlValue>)->Result<sql::SqlResult,String>{sql::execute(&stmt(s,args)).map_err(|e|e.code)}
fn ensure()->Result<(),String>{
    if !SCHEMA.load(Ordering::Relaxed){sql::batch(&[stmt("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, cat INTEGER NOT NULL, ts INTEGER NOT NULL, name TEXT NOT NULL, payload TEXT NOT NULL)",vec![]),stmt("CREATE INDEX IF NOT EXISTS items_cat_ts ON items (cat, ts)",vec![])],true).map_err(|e|e.code)?; SCHEMA.store(true,Ordering::Relaxed);}
    Ok(())
}
fn set(k:&str,v:Value)->Result<(),String>{kv::set(k.as_bytes(),&kv::Value::Json(v.to_string()),kv::SetOptions{ttl_seconds:None}).map_err(|e|e.code)}
fn get(k:&str)->Result<Option<kv::Value>,String>{kv::get(k.as_bytes()).map_err(|e|e.code)}
fn now()->u64{let t=wasip2::clocks::wall_clock::now(); t.seconds*1000+t.nanoseconds as u64/1_000_000}
fn seed(part:u64)->Result<Value,String>{
    let mut out=json!({});
    for s in STORES.split('+') {match s {
        "sql"=>{ensure()?; let mut statements=vec![];
            for first in (part*1000+1..part*1000+1001).step_by(100){
                let mut args=vec![];
                for id in first..first+100 {args.extend([int(id),int(id%100),int(id*10),text(format!("item-{id}")),text("x".repeat(150))]);}
                statements.push(stmt(&format!("INSERT OR REPLACE INTO items (id,cat,ts,name,payload) VALUES {}",vec!["(?,?,?,?,?)";100].join(",")),args));
            }
            sql::batch(&statements,true).map_err(|e|e.code)?; out[s]=json!(1000);
        },
        "kv"=>{for k in part*1000..part*1000+1000 {set(&format!("k/{k}"),json!({"n":k,"name":format!("key-{k}"),"pad":"x".repeat(160)}))?;} out[s]=json!(1000);},
        "blob"=>{let mut count=0; for n in part*26..std::cmp::min(256,part*26+26){blob::put(&format!("o/{n}"),Some("application/octet-stream"),&bytes(size(n))).map_err(|e|e.code)?;count+=1;}out[s]=json!(count);},
        _=>return Err("invalid store".into())
    }} Ok(out)
}
fn work()->Result<Value,String>{
    let mut out=json!({});
    for s in STORES.split('+') {
        if s=="sql" {ensure()?;}
        if MODE!="write" {let n=match s {
            "sql"=>exec("SELECT id, cat, ts, name FROM items WHERE id = ?",vec![int(1+rnd(10000))])?.rows.len()+exec("SELECT id, ts, name FROM items WHERE cat = ? AND ts >= ? ORDER BY ts LIMIT 20",vec![int(rnd(100)),int(rnd(100000))])?.rows.len(),
            "kv"=>get(&format!("k/{}",rnd(10000)))?.is_some() as usize+get(&format!("k/{}",rnd(10000)))?.is_some() as usize,
            "blob"=>blob::get(&format!("o/{}",rnd(256))).map_err(|e|e.code)?.map(|(_,v)|v.len()).unwrap_or(0),
            _=>return Err("invalid store".into())}; out[format!("{s}_r")]=json!(n);
        }
        if MODE!="read" {let n=match s {
            "sql"=>{let t=now(); (exec("INSERT INTO items (cat, ts, name, payload) VALUES (?, ?, ?, ?)",vec![int(rnd(100)),int(t),text(format!("new-{t}")),text("x".repeat(150))])?.rows_affected+exec("UPDATE items SET ts = ?, name = ? WHERE id = ?",vec![int(t),text(format!("upd-{t}")),int(1+rnd(10000))])?.rows_affected) as usize},
            "kv"=>{let k=rnd(10000);set(&format!("k/{k}"),json!({"n":k,"name":format!("key-{k}"),"at":now(),"pad":"x".repeat(160)}))?;1},
            "blob"=>{let n=(4096+rnd(60*1024+1)) as usize;blob::put(&format!("w/{}",rnd(512)),Some("application/octet-stream"),&bytes(n)).map_err(|e|e.code)?;n},
            _=>return Err("invalid store".into())};out[format!("{s}_w")]=json!(n);
        }
    }Ok(out)
}
fn cs()->Result<Value,String>{
    let cfg=match get("cfg")? {Some(kv::Value::Json(s))=>serde_json::from_str(&s).map_err(|e|e.to_string())?, _=>{let c=json!({"idx":0,"salt":format!("{:016x}{:016x}",rnd(u64::MAX),rnd(u64::MAX))});set("cfg",c.clone())?;c}};
    let salt=cfg["salt"].as_str().unwrap_or("");
    // Preserve JS insertion order (serde_json's map otherwise sorts f10 before f2).
    let doc=format!("{{{}}}",(0..64).map(|i|format!("\"f{i}\":\"{salt}:0:{i}:\"")).collect::<Vec<_>>().join(","));
    let hash=Sha256::digest(doc.as_bytes());let hex=hash[..8].iter().map(|b|format!("{b:02x}")).collect::<String>();Ok(json!({"svc":0,"hex":hex}))
}
impl Guest for Component {
    fn handle(req:IncomingRequest,out:ResponseOutparam){
        let path=req.path_with_query().unwrap_or_else(||"/".into());
        let result=if MODE=="cs" {cs()} else if path.starts_with("/seed") {let part=path.split("part=").nth(1).and_then(|x|x.parse().ok()).unwrap_or(0);seed(part)} else if path.starts_with("/count") {
            (||{let mut out=json!({});for s in STORES.split('+'){match s{"sql"=>{ensure()?;let r=exec("SELECT COUNT(*) FROM items",vec![])?;out["rows"]=match &r.rows[0][0]{sql::SqlValue::Integer(n)=>json!(n),_=>Value::Null};},"kv"=>out["kv_last"]=json!(get("k/9999")?.is_some()),"blob"=>out["blob_last"]=blob::head("o/255").map_err(|e|e.code)?.map(|m|json!(m.size)).unwrap_or(Value::Null),_=>()}}Ok(out)})()
        } else {work()};
        let (status,value)=match result{Ok(v)=>(200,v),Err(e)=>(500,json!({"error":e}))};
        let headers=Fields::new();headers.set("content-type",&[b"application/json".to_vec()]).unwrap();let response=OutgoingResponse::new(headers);response.set_status_code(status).unwrap();let body=response.body().unwrap();ResponseOutparam::set(out,Ok(response));let stream=body.write().unwrap();let data=value.to_string();for chunk in data.as_bytes().chunks(4096){stream.blocking_write_and_flush(chunk).unwrap();}drop(stream);OutgoingBody::finish(body,None).unwrap();
    }
}
