use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::error::{lua_err, pg_err};
use crate::value::Value;

#[derive(Clone, Debug)]
pub struct PoolConfig {
    pub connstr: String,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub dbname: Option<String>,
    pub application_name: Option<String>,
    pub connect_timeout: Option<f64>,
    pub tls_mode: String,
    pub root_cert: Option<String>,
    pub client_cert: Option<String>,
    pub client_key: Option<String>,
    pub max_size: usize,
}

pub struct PoolInner {
    pub cfg: PoolConfig,
    pub idle: Mutex<VecDeque<Arc<crate::conn::ConnState>>>,
    pub permits: Arc<tokio::sync::Semaphore>,
}

pub type PoolHandle = Arc<PoolInner>;

struct PoolRegistry { next_id: AtomicU64, map: Mutex<BTreeMap<u64, PoolHandle>> }
static POOLS: OnceLock<PoolRegistry> = OnceLock::new();
fn reg() -> &'static PoolRegistry { POOLS.get_or_init(|| PoolRegistry { next_id: AtomicU64::new(1), map: Mutex::new(BTreeMap::new()) }) }

pub fn insert(inner: PoolInner) -> u64 { let r=reg(); let id=r.next_id.fetch_add(1,Ordering::Relaxed); r.map.lock().unwrap().insert(id, Arc::new(inner)); id }
pub fn get(id: u64) -> Option<PoolHandle> { reg().map.lock().unwrap().get(&id).cloned() }
pub fn remove(id: u64) { reg().map.lock().unwrap().remove(&id); }

pub fn release_idle(pool_id: u64, state: Arc<crate::conn::ConnState>) {
    if let Some(pool) = get(pool_id) {
        pool.idle.lock().unwrap().push_back(state);
        pool.permits.add_permits(1);
    } else {
        // Pool was closed/removed; drop connection and return permit to avoid leaking capacity.
        drop(state);
    }
}


pub fn release_permit_only(pool_id: u64) {
    if let Some(pool) = get(pool_id) {
        pool.permits.add_permits(1);
    }
    // If pool is gone, the semaphore was owned by the pool and will be dropped with it.
}

#[repr(C)] struct PoolUserData { id: u64 }
unsafe fn ensure_pool_metatable(lua: gmod::lua::State) {
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Pool"));
    if lua.is_table(-1) { lua.pop(); return; }
    lua.pop(); lua.create_table(0, 4);
    lua.push_function(pool_gc); lua.set_field(-2, gmod::lua_string!("__gc"));
    lua.push_function(pool_tostring); lua.set_field(-2, gmod::lua_string!("__tostring"));
    lua.create_table(0, 8);
    push_method(lua, c"id", pool_id); push_method(lua, c"acquire", pool_acquire); push_method(lua, c"status", pool_status); push_method(lua, c"close", pool_close);
    lua.set_field(-2, gmod::lua_string!("__index"));
    lua.set_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Pool"));
}
pub unsafe fn push_pool_userdata(lua: gmod::lua::State, id: u64) {
    ensure_pool_metatable(lua); let _ = lua.new_userdata(PoolUserData { id }, None);
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Pool")); lua.set_metatable(-2);
}
unsafe fn get_pool_id(lua: gmod::lua::State, index: i32) -> Result<u64, Value> { let ptr = lua.to_userdata(index) as *mut PoolUserData; if ptr.is_null() { return Err(lua_err("expected Pool userdata")); } Ok((*ptr).id) }
unsafe fn push_method(lua: gmod::lua::State, name: &std::ffi::CStr, f: gmod::lua::LuaFunction) { lua.push_function(f); lua.set_field(-2, name.as_ptr()); }

#[gmod::lua_function] unsafe extern "C-unwind" fn pool_gc(lua: gmod::lua::State) -> i32 { if let Ok(id)=get_pool_id(lua,1){ remove(id);} 0 }
#[gmod::lua_function] unsafe extern "C-unwind" fn pool_tostring(lua: gmod::lua::State) -> i32 { match get_pool_id(lua,1){ Ok(id)=>{lua.push_string(&format!("Pool({id})"));1} Err(_)=>{lua.push_string("Pool(invalid)");1} } }
#[gmod::lua_function] unsafe extern "C-unwind" fn pool_id(lua: gmod::lua::State) -> i32 { match get_pool_id(lua,1){ Ok(id)=>{lua.push_number(id as f64);1} Err(e)=>{lua.push_nil();e.push(lua);2} } }
#[gmod::lua_function] unsafe extern "C-unwind" fn pool_close(lua: gmod::lua::State) -> i32 { match get_pool_id(lua,1){ Ok(id)=>{remove(id); lua.push_boolean(true);1} Err(e)=>{lua.push_nil();e.push(lua);2} } }

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_status(lua: gmod::lua::State) -> i32 {
    let id = match get_pool_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let pool = match get(id) { Some(p) => p, None => { lua.push_nil(); lua_err("pool is invalid or closed").push(lua); return 2; } };
    let mut m = BTreeMap::new();
    let idle = pool.idle.lock().unwrap().len() as i64;
    let available = pool.permits.available_permits() as i64;
    m.insert("max_size".into(), Value::Integer(pool.cfg.max_size as i64));
    m.insert("idle".into(), Value::Integer(idle));
    m.insert("available".into(), Value::Integer(available));
    m.insert("in_use".into(), Value::Integer(pool.cfg.max_size as i64 - available));
    Value::Map(m).push(lua);
    1
}

fn build_config(cfg: &PoolConfig) -> Result<tokio_postgres::Config, Value> {
    let mut config: tokio_postgres::Config = cfg.connstr.parse().map_err(pg_err)?;
    if let Some(v)=&cfg.host { config.host(v); }
    if let Some(v)=cfg.port { config.port(v); }
    if let Some(v)=&cfg.user { config.user(v); }
    if let Some(v)=&cfg.password { config.password(v); }
    if let Some(v)=&cfg.dbname { config.dbname(v); }
    if let Some(v)=&cfg.application_name { config.application_name(v); }
    if let Some(v)=cfg.connect_timeout { config.connect_timeout(std::time::Duration::from_secs_f64(v.max(0.0))); }
    Ok(config)
}

async fn connect_new(cfg: &PoolConfig) -> Result<Arc<crate::conn::ConnState>, Value> {
    let config = build_config(cfg)?;
    match cfg.tls_mode.as_str() {
        "disable" | "off" | "false" | "0" => {
            let (client, connection) = config.connect(tokio_postgres::NoTls).await.map_err(pg_err)?;
            let token = client.cancel_token();
            let state = Arc::new(crate::conn::ConnState {
                client: crate::conn::ClientKind::Direct(client),
                notifications: Mutex::new(Vec::new()),
                cancel_token: Some(token),
                cancel_connector: crate::conn::CancelConnector::NoTls,
                pool_id: std::sync::Mutex::new(None),
                prepared: Mutex::new(BTreeMap::new()),
            });
            let h = state.clone();
            tokio::spawn(async move {
                let mut conn = connection;
                loop {
                    let msg = std::future::poll_fn(|cx| conn.poll_message(cx)).await;
                    match msg {
                        Some(Ok(tokio_postgres::AsyncMessage::Notification(n))) => {
                            let mut m = BTreeMap::new();
                            m.insert("channel".into(), Value::String(n.channel().to_string()));
                            m.insert("payload".into(), Value::String(n.payload().to_string()));
                            m.insert("process_id".into(), Value::Integer(n.process_id() as i64));
                            if let Ok(mut q) = h.notifications.lock() { q.push(Value::Map(m)); }
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break,
                    }
                }
            });
            Ok(state)
        }
        "require" | "on" | "true" | "1" | "prefer" => {
            let tls_cfg = crate::make_rustls_config(cfg.root_cert.as_deref(), cfg.client_cert.as_deref(), cfg.client_key.as_deref())?;
            let tls = tokio_postgres_rustls::MakeRustlsConnect::new(tls_cfg);
            let cancel_connector = crate::conn::CancelConnector::Rustls(tls.clone());
            let (client, connection) = config.connect(tls).await.map_err(pg_err)?;
            let token = client.cancel_token();
            let state = Arc::new(crate::conn::ConnState {
                client: crate::conn::ClientKind::Direct(client),
                notifications: Mutex::new(Vec::new()),
                cancel_token: Some(token),
                cancel_connector,
                pool_id: std::sync::Mutex::new(None),
                prepared: Mutex::new(BTreeMap::new()),
            });
            let h = state.clone();
            tokio::spawn(async move {
                let mut conn = connection;
                loop {
                    let msg = std::future::poll_fn(|cx| conn.poll_message(cx)).await;
                    match msg {
                        Some(Ok(tokio_postgres::AsyncMessage::Notification(n))) => {
                            let mut m = BTreeMap::new();
                            m.insert("channel".into(), Value::String(n.channel().to_string()));
                            m.insert("payload".into(), Value::String(n.payload().to_string()));
                            m.insert("process_id".into(), Value::Integer(n.process_id() as i64));
                            if let Ok(mut q) = h.notifications.lock() { q.push(Value::Map(m)); }
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break,
                    }
                }
            });
            Ok(state)
        }
        other => Err(crate::value::err_map("invalid_argument", Some("invalid"), format!("unsupported tls mode: {other} (use disable/require)"))),
    }
}

pub(crate) async fn acquire_conn(pool_id: u64) -> Result<u64, Value> {
    let pool = get(pool_id).ok_or_else(|| lua_err("pool is invalid or closed"))?;
    let permit = pool.permits.clone().acquire_owned().await.map_err(|e| crate::value::err_map("pool", Some("pool"), e.to_string()))?;

    // Try idle first. Do not forget the permit until we actually return a live connection.
    loop {
        let idle = pool.idle.lock().unwrap().pop_front();
        let Some(state) = idle else { break; };
        if state.client.client().is_closed() {
            continue;
        }
        match crate::conn::prepare_for_reuse(&state).await {
            Ok(()) => {
                *state.pool_id.lock().unwrap() = Some(pool_id);
                std::mem::forget(permit); // balanced by release_idle/release_permit_only
                let cid = crate::conn::insert_handle(state);
                return Ok(cid);
            }
            Err(_) => {
                // Stale/broken session: drop and try next idle connection.
                continue;
            }
        }
    }

    match connect_new(&pool.cfg).await {
        Ok(state) => {
            *state.pool_id.lock().unwrap() = Some(pool_id);
            std::mem::forget(permit); // balanced by release_idle/release_permit_only
            let cid = crate::conn::insert_handle(state);
            Ok(cid)
        }
        Err(e) => {
            drop(permit);
            Err(e)
        }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_acquire(lua: gmod::lua::State) -> i32 {
    let id = match get_pool_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let callback = crate::util::opt_callback(lua, 2);
    let task_id = crate::runtime::submit(callback, move |ctx| async move {
        ctx.check_cancelled()?;
        let cid = acquire_conn(id).await?;
        Ok(Value::Conn(cid))
    });
    crate::task::push_task_userdata(lua, task_id);
    1
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::Value;
    use std::time::Duration;

    fn cfg_from_env(max_size: usize) -> Option<PoolConfig> {
        let connstr = std::env::var("TEST_DATABASE_URL").ok()?;
        Some(PoolConfig {
            connstr,
            host: None,
            port: None,
            user: None,
            password: None,
            dbname: None,
            application_name: Some("gmsv_postgres_pool_test".into()),
            connect_timeout: Some(2.0),
            tls_mode: "disable".into(),
            root_cert: None,
            client_cert: None,
            client_key: None,
            max_size,
        })
    }

    fn make_pool(max_size: usize) -> Option<(u64, PoolHandle)> {
        let cfg = cfg_from_env(max_size)?;
        let inner = PoolInner {
            cfg,
            idle: Mutex::new(VecDeque::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(max_size)),
        };
        let handle = Arc::new(inner);
        let r = reg();
        let id = r.next_id.fetch_add(1, Ordering::Relaxed);
        r.map.lock().unwrap().insert(id, handle.clone());
        Some((id, handle))
    }

    async fn query_scalar_i64(conn_id: u64, sql: &str) -> i64 {
        let state = crate::conn::get(conn_id).expect("conn");
        let row = state.client.client().query_one(sql, &[]).await.expect("query_one");
        row.get::<_, i64>(0)
    }

    async fn exec_sql(conn_id: u64, sql: &str) {
        let state = crate::conn::get(conn_id).expect("conn");
        state.client.client().batch_execute(sql).await.expect("exec");
    }

    #[tokio::test]
    async fn failed_connect_does_not_leak_pool_capacity() {
        let Some(mut cfg) = cfg_from_env(1) else { return };
        cfg.port = Some(1);
        cfg.connect_timeout = Some(1.0);
        let pool = PoolInner {
            cfg,
            idle: Mutex::new(VecDeque::new()),
            permits: Arc::new(tokio::sync::Semaphore::new(1)),
        };
        let handle = Arc::new(pool);
        let r = reg();
        let id = r.next_id.fetch_add(1, Ordering::Relaxed);
        r.map.lock().unwrap().insert(id, handle.clone());

        let err1 = acquire_conn(id).await.expect_err("first connect should fail");
        match err1 {
            Value::Map(_) => {}
            _ => panic!("expected error map"),
        }
        let err2 = acquire_conn(id).await.expect_err("second connect should fail");
        match err2 {
            Value::Map(_) => {}
            _ => panic!("expected error map"),
        }

        assert_eq!(handle.permits.available_permits(), 1);
        assert_eq!(handle.idle.lock().unwrap().len(), 0);
        remove(id);
    }

    #[tokio::test]
    async fn dirty_transaction_is_reset_before_reuse() {
        let Some((pool_id, pool)) = make_pool(1) else { return };

        let conn_id = acquire_conn(pool_id).await.expect("acquire");
        exec_sql(conn_id, "DROP TABLE IF EXISTS pool_dirty_test").await;
        exec_sql(conn_id, "CREATE TABLE pool_dirty_test(id int)").await;
        exec_sql(conn_id, "BEGIN").await;
        exec_sql(conn_id, "INSERT INTO pool_dirty_test(id) VALUES (1)").await;

        // Drop handle without commit/rollback; remove() should reset before returning to pool.
        crate::conn::remove(conn_id);
        tokio::time::sleep(Duration::from_millis(200)).await;

        let conn_id2 = acquire_conn(pool_id).await.expect("reacquire");
        let count = query_scalar_i64(conn_id2, "SELECT count(*)::int8 FROM pool_dirty_test").await;
        assert_eq!(count, 0, "dirty uncommitted row must not be visible after reuse");
        crate::conn::remove(conn_id2);
        tokio::time::sleep(Duration::from_millis(100)).await;
        remove(pool_id);
        // pool dropped
        assert_eq!(pool.permits.available_permits(), 1);
    }
}
