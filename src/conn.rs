use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tokio_postgres::{Client, Row};

use crate::error::{internal_err, lua_err, pg_err, GResult};
use crate::params::Param;
use crate::value::Value;

pub enum ClientKind {
    Direct(Client),
}

impl ClientKind {
    pub fn client(&self) -> &Client {
        match self {
            ClientKind::Direct(c) => c,
        }
    }
}

#[derive(Clone)]
pub enum CancelConnector {
    NoTls,
    Rustls(tokio_postgres_rustls::MakeRustlsConnect),
}

pub struct ConnState {
    pub client: ClientKind,
    pub notifications: Mutex<Vec<Value>>,
    pub cancel_token: Option<tokio_postgres::CancelToken>,
    pub cancel_connector: CancelConnector,
    pub pool_id: Mutex<Option<u64>>,
    pub prepared: Mutex<BTreeMap<String, tokio_postgres::Statement>>,
}

pub type ConnHandle = Arc<ConnState>;

#[derive(Clone)]
struct TaskCancelRegistration {
    token: tokio_postgres::CancelToken,
    connector: CancelConnector,
}

fn task_cancels() -> &'static Mutex<BTreeMap<u64, TaskCancelRegistration>> {
    static TASK_CANCELS: OnceLock<Mutex<BTreeMap<u64, TaskCancelRegistration>>> = OnceLock::new();
    TASK_CANCELS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn register_task_cancel(task_id: u64, conn_id: u64) {
    let Some(state) = get(conn_id) else { return; };
    let Some(token) = state.cancel_token.clone() else { return; };
    let registration = TaskCancelRegistration {
        token,
        connector: state.cancel_connector.clone(),
    };
    if let Ok(mut cancels) = task_cancels().lock() {
        cancels.insert(task_id, registration);
    }
}

fn unregister_task_cancel(task_id: u64) {
    if let Ok(mut cancels) = task_cancels().lock() {
        cancels.remove(&task_id);
    }
}

pub fn clear_task_cancels() {
    if let Ok(mut cancels) = task_cancels().lock() {
        cancels.clear();
    }
}

pub fn cancel_task_query(task_id: u64) {
    let registration = match task_cancels().lock() {
        Ok(cancels) => cancels.get(&task_id).cloned(),
        Err(_) => None,
    };
    let Some(registration) = registration else { return; };

    crate::runtime::spawn(async move {
        match registration.connector {
            CancelConnector::NoTls => { let _ = registration.token.cancel_query(tokio_postgres::NoTls).await; }
            CancelConnector::Rustls(tls) => { let _ = registration.token.cancel_query(tls).await; }
        }
    });
}

struct ConnRegistry {
    next_id: AtomicU64,
    map: Mutex<BTreeMap<u64, ConnHandle>>,
}

static CONNS: OnceLock<ConnRegistry> = OnceLock::new();

fn reg() -> &'static ConnRegistry {
    CONNS.get_or_init(|| ConnRegistry {
        next_id: AtomicU64::new(1),
        map: Mutex::new(BTreeMap::new()),
    })
}

pub fn insert_handle(state: ConnHandle) -> u64 {
    let r = reg();
    let id = r.next_id.fetch_add(1, Ordering::Relaxed);
    r.map.lock().unwrap().insert(id, state);
    id
}

pub fn insert_state(state: ConnState) -> u64 {
    insert_handle(Arc::new(state))
}

pub fn insert(client: Client) -> u64 {
    let cancel_token = Some(client.cancel_token());
    insert_state(ConnState {
        client: ClientKind::Direct(client),
        notifications: Mutex::new(Vec::new()),
        cancel_token,
        cancel_connector: CancelConnector::NoTls,
        pool_id: Mutex::new(None),
        prepared: Mutex::new(BTreeMap::new()),
    })
}

pub fn get(id: u64) -> Option<ConnHandle> {
    reg().map.lock().unwrap().get(&id).cloned()
}

pub fn remove(id: u64) {
    let removed = reg().map.lock().unwrap().remove(&id);
    if let Some(state) = removed {
        let pool_id = state.pool_id.lock().unwrap().take();
        if let Some(pool_id) = pool_id {
            crate::runtime::spawn(async move {
                let can_reuse = prepare_for_reuse(&state).await.is_ok();
                if can_reuse {
                    crate::pool::release_idle(pool_id, state);
                } else {
                    crate::pool::release_permit_only(pool_id);
                }
            });
        }
    }
}

pub async fn prepare_for_reuse(state: &ConnState) -> GResult<()> {
    if state.client.client().is_closed() {
        return Err(lua_err("connection is closed"));
    }
    // Best-effort rollback for aborted/leftover transaction, then full session reset.
    let _ = state.client.client().batch_execute("ROLLBACK").await;
    state
        .client
        .client()
        .batch_execute("DISCARD ALL")
        .await
        .map_err(pg_err)?;
    if let Ok(mut prepared) = state.prepared.lock() {
        prepared.clear();
    }
    if let Ok(mut notifications) = state.notifications.lock() {
        notifications.clear();
    }
    Ok(())
}

pub fn with_client<T, F>(id: u64, f: F) -> GResult<T>
where
    F: FnOnce(&Client) -> GResult<T>,
{
    let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
    f(state.client.client())
}

pub fn take_notifications(id: u64) -> GResult<Vec<Value>> {
    let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
    let mut n = state.notifications.lock().map_err(|_| internal_err("notifications lock poisoned"))?;
    Ok(std::mem::take(&mut *n))
}

pub fn push_notification(handle: &ConnHandle, payload: Value) {
    if let Ok(mut n) = handle.notifications.lock() {
        n.push(payload);
    }
}

#[repr(C)]
struct ConnUserData {
    id: u64,
}

unsafe fn ensure_conn_metatable(lua: gmod::lua::State) {
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Connection"));
    if lua.is_table(-1) {
        lua.pop();
        return;
    }
    lua.pop();
    lua.create_table(0, 8);

    lua.push_function(conn_gc);
    lua.set_field(-2, gmod::lua_string!("__gc"));

    lua.create_table(0, 32);
    register_conn_methods(lua);
    lua.set_field(-2, gmod::lua_string!("__index"));

    lua.push_function(conn_tostring);
    lua.set_field(-2, gmod::lua_string!("__tostring"));

    lua.set_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Connection"));
}

pub unsafe fn push_conn_userdata(lua: gmod::lua::State, id: u64) {
    ensure_conn_metatable(lua);
    let _ptr = lua.new_userdata(ConnUserData { id }, None) as *mut ConnUserData;
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Connection"));
    lua.set_metatable(-2);
}

#[repr(C)]
struct PreparedUserData {
    conn_id: u64,
    sql: String,
    stmt: tokio_postgres::Statement,
    closed: bool,
}

unsafe fn ensure_prepared_metatable(lua: gmod::lua::State) {
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.PreparedStatement"));
    if lua.is_table(-1) {
        lua.pop();
        return;
    }
    lua.pop();
    lua.create_table(0, 4);

    lua.push_function(prepared_tostring);
    lua.set_field(-2, gmod::lua_string!("__tostring"));

    lua.create_table(0, 5);
    push_method(lua, c"query", prepared_query);
    push_method(lua, c"exec", prepared_exec);
    push_method(lua, c"close", prepared_close);
    push_method(lua, c"is_closed", prepared_is_closed);
    push_method(lua, c"info", prepared_info);
    lua.set_field(-2, gmod::lua_string!("__index"));

    lua.set_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.PreparedStatement"));
}

pub unsafe fn push_prepared_userdata(lua: gmod::lua::State, value: crate::value::PreparedStatementValue) {
    ensure_prepared_metatable(lua);
    let _ptr = lua.new_userdata(
        PreparedUserData {
            conn_id: value.conn_id,
            sql: value.sql,
            stmt: value.stmt,
            closed: false,
        },
        None,
    );
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.PreparedStatement"));
    lua.set_metatable(-2);
}

unsafe fn get_prepared(lua: gmod::lua::State, index: i32) -> Result<*mut PreparedUserData, Value> {
    let ptr = lua.to_userdata(index) as *mut PreparedUserData;
    if ptr.is_null() {
        return Err(lua_err("expected PreparedStatement userdata"));
    }
    Ok(ptr)
}

unsafe fn get_conn_id(lua: gmod::lua::State, index: i32) -> Result<u64, Value> {
    let ptr = lua.to_userdata(index) as *mut ConnUserData;
    if ptr.is_null() {
        return Err(lua_err("expected Connection userdata"));
    }
    Ok((*ptr).id)
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_gc(lua: gmod::lua::State) -> i32 {
    if let Ok(id) = get_conn_id(lua, 1) {
        remove(id);
    }
    0
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_tostring(lua: gmod::lua::State) -> i32 {
    match get_conn_id(lua, 1) {
        Ok(id) => {
            lua.push_string(&format!("Connection({id})"));
            1
        }
        Err(_) => {
            lua.push_string("Connection(invalid)");
            1
        }
    }
}

unsafe fn read_optional_params(lua: gmod::lua::State, index: i32) -> Result<Vec<Param>, Value> {
    if lua.is_function(index) {
        return Ok(Vec::new());
    }
    crate::util::read_params(lua, index)
}

unsafe fn push_method(lua: gmod::lua::State, name: &std::ffi::CStr, f: gmod::lua::LuaFunction) {
    lua.push_function(f);
    lua.set_field(-2, name.as_ptr());
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn prepared_tostring(lua: gmod::lua::State) -> i32 {
    match get_prepared(lua, 1) {
        Ok(p) => {
            let name = statement_name(&(*p).stmt).unwrap_or_else(|| "unknown".into());
            lua.push_string(&format!("PreparedStatement({name})"));
            1
        }
        Err(_) => {
            lua.push_string("PreparedStatement(invalid)");
            1
        }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn prepared_is_closed(lua: gmod::lua::State) -> i32 {
    match get_prepared(lua, 1) {
        Ok(p) => {
            lua.push_boolean((*p).closed);
            1
        }
        Err(e) => {
            lua.push_nil();
            e.push(lua);
            2
        }
    }
}

fn statement_name(stmt: &tokio_postgres::Statement) -> Option<String> {
    let debug = format!("{stmt:?}");
    let marker = "name: \"";
    let start = debug.find(marker)? + marker.len();
    let rest = &debug[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn prepared_info(lua: gmod::lua::State) -> i32 {
    let p = match get_prepared(lua, 1) { Ok(p) => p, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let stmt = &(*p).stmt;

    let params = stmt.params().iter().map(|t| Value::String(t.name().to_string())).collect::<Vec<_>>();
    let columns = stmt.columns().iter().map(|c| Value::String(c.name().to_string())).collect::<Vec<_>>();

    let param_details = stmt.params().iter().enumerate().map(|(index, t)| {
        let mut m = BTreeMap::new();
        // PostgreSQL exposes ordered `$1..$n` placeholders, not user-defined
        // parameter names. `name` is a convenience alias; `type` is the type name.
        m.insert("name".into(), Value::String(format!("${}", index + 1)));
        m.insert("position".into(), Value::Integer(index as i64 + 1));
        m.insert("type".into(), Value::String(t.name().to_string()));
        m.insert("type_oid".into(), Value::Integer(t.oid() as i64));
        m.insert("type_schema".into(), Value::String(t.schema().to_string()));
        Value::Map(m)
    }).collect::<Vec<_>>();

    let column_details = stmt.columns().iter().map(|c| {
        let ty = c.type_();
        let mut m = BTreeMap::new();
        m.insert("name".into(), Value::String(c.name().to_string()));
        m.insert("type".into(), Value::String(ty.name().to_string()));
        m.insert("type_oid".into(), Value::Integer(ty.oid() as i64));
        m.insert("type_schema".into(), Value::String(ty.schema().to_string()));
        m.insert("table_oid".into(), match c.table_oid() { Some(v) => Value::Integer(v as i64), None => Value::Nil });
        m.insert("column_id".into(), match c.column_id() { Some(v) => Value::Integer(v as i64), None => Value::Nil });
        m.insert("type_modifier".into(), Value::Integer(c.type_modifier() as i64));
        Value::Map(m)
    }).collect::<Vec<_>>();

    let mut m = BTreeMap::new();
    m.insert("params".into(), Value::Array(params));
    m.insert("columns".into(), Value::Array(columns));
    m.insert("param_details".into(), Value::Array(param_details));
    m.insert("column_details".into(), Value::Array(column_details));
    Value::Map(m).push(lua);
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn prepared_query(lua: gmod::lua::State) -> i32 {
    let p = match get_prepared(lua, 1) { Ok(p) => p, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    if (*p).closed {
        lua.push_nil();
        lua_err("prepared statement is closed").push(lua);
        return 2;
    }
    let id = (*p).conn_id;
    let stmt = (*p).stmt.clone();
    let params = match read_optional_params(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_conn_task_async(lua, id, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let refs = params_as_refs(&params);
        let rows = client.query(&stmt, &refs).await.map_err(pg_err)?;
        Ok(rows_to_value(rows, false))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn prepared_exec(lua: gmod::lua::State) -> i32 {
    let p = match get_prepared(lua, 1) { Ok(p) => p, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    if (*p).closed {
        lua.push_nil();
        lua_err("prepared statement is closed").push(lua);
        return 2;
    }
    let id = (*p).conn_id;
    let stmt = (*p).stmt.clone();
    let params = match read_optional_params(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_conn_task_async(lua, id, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let refs = params_as_refs(&params);
        let affected = client.execute(&stmt, &refs).await.map_err(pg_err)?;
        let mut m = BTreeMap::new();
        m.insert("affected_rows".into(), Value::Integer(affected as i64));
        Ok(Value::Map(m))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn prepared_close(lua: gmod::lua::State) -> i32 {
    let p = match get_prepared(lua, 1) { Ok(p) => p, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let id = (*p).conn_id;
    let sql = (*p).sql.clone();
    let name = match statement_name(&(*p).stmt) { Some(name) => name, None => { lua.push_nil(); lua_err("could not identify prepared statement name").push(lua); return 2; } };
    let already_closed = (*p).closed;
    (*p).closed = true;
    push_task_async(lua, move |_ctx| async move {
        if already_closed {
            return Ok(Value::Bool(true));
        }
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let deallocate = format!("DEALLOCATE {}", quote_ident_sql(&name));
        client.batch_execute(&deallocate).await.map_err(pg_err)?;
        let should_remove_cache = match state.prepared.lock() {
            Ok(prepared) => prepared.get(&sql).map(|stmt| statement_name(stmt).map(|n| n == name).unwrap_or(false)).unwrap_or(false),
            Err(_) => return Err(internal_err("prepared lock poisoned")),
        };
        if should_remove_cache {
            remove_prepared(&state.prepared, &sql)?;
        }
        Ok(Value::Bool(true))
    })
}

unsafe fn register_conn_methods(lua: gmod::lua::State) {
    push_method(lua, c"id", conn_id);
    push_method(lua, c"close", conn_close);
    push_method(lua, c"is_closed", conn_is_closed);
    push_method(lua, c"query", conn_query);
    push_method(lua, c"exec", conn_exec);
    push_method(lua, c"query_one", conn_query_one);
    push_method(lua, c"prepare", conn_prepare);
    push_method(lua, c"query_prepared", conn_query_prepared);
    push_method(lua, c"exec_prepared", conn_exec_prepared);
    push_method(lua, c"clear_prepared", conn_clear_prepared);
    push_method(lua, c"begin", conn_begin);
    push_method(lua, c"commit", conn_commit);
    push_method(lua, c"rollback", conn_rollback);
    push_method(lua, c"ping", conn_ping);
    push_method(lua, c"simple_query", conn_simple_query);
    push_method(lua, c"batch", conn_batch);
    push_method(lua, c"listen", conn_listen);
    push_method(lua, c"unlisten", conn_unlisten);
    push_method(lua, c"notify", conn_notify);
    push_method(lua, c"poll_notifications", conn_poll_notifications);
    push_method(lua, c"savepoint", conn_savepoint);
    push_method(lua, c"release_savepoint", conn_release_savepoint);
    push_method(lua, c"rollback_to", conn_rollback_to);
    push_method(lua, c"copy_out", conn_copy_out);
    push_method(lua, c"copy_in", conn_copy_in);
    push_method(lua, c"cancel_request", conn_cancel_request);
    push_method(lua, c"backend_pid", conn_backend_pid);
    push_method(lua, c"declare_cursor", conn_declare_cursor);
    push_method(lua, c"fetch_cursor", conn_fetch_cursor);
    push_method(lua, c"close_cursor", conn_close_cursor);
}

unsafe fn push_task_async<F, Fut>(lua: gmod::lua::State, job: F) -> i32
where
    F: FnOnce(crate::runtime::TaskContext) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = GResult<Value>> + Send + 'static,
{
    let cb = crate::util::opt_callback(lua, 2)
        .or_else(|| crate::util::opt_callback(lua, 3))
        .or_else(|| crate::util::opt_callback(lua, 4))
        .or_else(|| crate::util::opt_callback(lua, 5));
    let id = crate::runtime::submit(cb, job);
    crate::task::push_task_userdata(lua, id);
    1
}

unsafe fn push_conn_task_async<F, Fut>(lua: gmod::lua::State, conn_id: u64, job: F) -> i32
where
    F: FnOnce(crate::runtime::TaskContext) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = GResult<Value>> + Send + 'static,
{
    let cb = crate::util::opt_callback(lua, 2)
        .or_else(|| crate::util::opt_callback(lua, 3))
        .or_else(|| crate::util::opt_callback(lua, 4))
        .or_else(|| crate::util::opt_callback(lua, 5));
    let id = crate::runtime::submit(cb, move |ctx| async move {
        if ctx.is_cancelled() {
            return Err(crate::value::err_map("cancelled", Some("task"), "task cancelled"));
        }

        register_task_cancel(ctx.task_id, conn_id);
        let result = job(ctx.clone()).await;

        if result.is_err() && ctx.is_cancelled() {
            if let Some(state) = get(conn_id) {
                let _ = state.client.client().batch_execute("ROLLBACK").await;
            }
        }

        unregister_task_cancel(ctx.task_id);
        result
    });
    crate::task::push_task_userdata(lua, id);
    1
}

fn row_to_value(row: &Row) -> Value {
    let mut m = BTreeMap::new();
    for (i, col) in row.columns().iter().enumerate() {
        let name = col.name().to_string();
        let val = pg_value_to_lua(row, i);
        m.insert(name, val);
    }
    Value::Map(m)
}

fn pg_value_to_lua(row: &Row, idx: usize) -> Value {
    use tokio_postgres::types::Type;
    let col = &row.columns()[idx];
    let ty = col.type_();


    match *ty {
        Type::BOOL => row.try_get::<_, bool>(idx).map(Value::Bool).unwrap_or(Value::Nil),
        Type::INT2 => row.try_get::<_, i16>(idx).map(|v| Value::Integer(v as i64)).unwrap_or(Value::Nil),
        Type::INT4 => row.try_get::<_, i32>(idx).map(|v| Value::Integer(v as i64)).unwrap_or(Value::Nil),
        Type::INT8 => row.try_get::<_, i64>(idx).map(Value::Integer).unwrap_or(Value::Nil),
        Type::FLOAT4 => row.try_get::<_, f32>(idx).map(|v| Value::Number(v as f64)).unwrap_or(Value::Nil),
        Type::FLOAT8 => row.try_get::<_, f64>(idx).map(Value::Number).unwrap_or(Value::Nil),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
            row.try_get::<_, String>(idx).map(Value::String).unwrap_or(Value::Nil)
        }
        Type::JSON | Type::JSONB => row.try_get::<_, serde_json::Value>(idx).map(json_to_value).unwrap_or(Value::Nil),
        Type::BYTEA => row.try_get::<_, Vec<u8>>(idx).map(Value::Blob).unwrap_or(Value::Nil),
        Type::UUID => row.try_get::<_, uuid::Uuid>(idx).map(|v| Value::String(v.to_string())).unwrap_or(Value::Nil),
        Type::TIMESTAMP => row.try_get::<_, chrono::NaiveDateTime>(idx).map(|v| Value::String(v.format("%Y-%m-%d %H:%M:%S%.6f").to_string())).unwrap_or(Value::Nil),
        Type::TIMESTAMPTZ => row.try_get::<_, chrono::DateTime<chrono::Utc>>(idx).map(|v| Value::String(v.to_rfc3339())).unwrap_or(Value::Nil),
        Type::DATE => row.try_get::<_, chrono::NaiveDate>(idx).map(|v| Value::String(v.to_string())).unwrap_or(Value::Nil),
        Type::TIME => row.try_get::<_, chrono::NaiveTime>(idx).map(|v| Value::String(v.to_string())).unwrap_or(Value::Nil),
        _ => {
            if let Ok(s) = row.try_get::<_, String>(idx) {
                Value::String(s)
            } else if let Ok(b) = row.try_get::<_, Vec<u8>>(idx) {
                Value::Blob(b)
            } else {
                Value::String(format!("<unsupported {}>", ty.name()))
            }
        }
    }
}

fn json_to_value(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Nil,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Integer(i)
            } else if let Some(f) = n.as_f64() {
                Value::Number(f)
            } else {
                Value::Nil
            }
        }
        serde_json::Value::String(s) => Value::String(s),
        serde_json::Value::Array(arr) => Value::Array(arr.into_iter().map(json_to_value).collect()),
        serde_json::Value::Object(map) => {
            let mut out = BTreeMap::new();
            for (k, v) in map {
                out.insert(k, json_to_value(v));
            }
            Value::Map(out)
        }
    }
}

fn row_to_array_value(row: &Row) -> Value {
    let mut arr = Vec::with_capacity(row.columns().len());
    for i in 0..row.columns().len() {
        arr.push(pg_value_to_lua(row, i));
    }
    Value::Array(arr)
}

fn rows_to_value(rows: Vec<Row>, as_arrays: bool) -> Value {
    if as_arrays {
        Value::Array(rows.iter().map(row_to_array_value).collect())
    } else {
        Value::Array(rows.iter().map(row_to_value).collect())
    }
}

fn columns_value(rows: &[Row]) -> Value {
    if rows.is_empty() {
        return Value::Array(Vec::new());
    }
    Value::Array(rows[0].columns().iter().map(|c| {
        let ty = c.type_();
        let mut m = BTreeMap::new();
        m.insert("name".into(), Value::String(c.name().to_string()));
        m.insert("type".into(), Value::String(ty.name().to_string()));
        m.insert("type_oid".into(), Value::Integer(ty.oid() as i64));
        m.insert("type_schema".into(), Value::String(ty.schema().to_string()));
        m.insert("table_oid".into(), match c.table_oid() { Some(v) => Value::Integer(v as i64), None => Value::Nil });
        m.insert("column_id".into(), match c.column_id() { Some(v) => Value::Integer(v as i64), None => Value::Nil });
        m.insert("type_modifier".into(), Value::Integer(c.type_modifier() as i64));
        Value::Map(m)
    }).collect())
}

fn params_as_refs(params: &[Param]) -> Vec<&(dyn tokio_postgres::types::ToSql + Sync)> {
    params.iter().map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync)).collect()
}

fn is_invalid_sql_statement_name(error: &tokio_postgres::Error) -> bool {
    error.as_db_error().map(|db| db.code().code() == "26000").unwrap_or(false)
}

fn remove_prepared(cache: &Mutex<BTreeMap<String, tokio_postgres::Statement>>, sql: &str) -> GResult<()> {
    cache.lock().map_err(|_| internal_err("prepared lock poisoned"))?.remove(sql);
    Ok(())
}

async fn prepared_statement(
    client: &Client,
    cache: &Mutex<BTreeMap<String, tokio_postgres::Statement>>,
    sql: &str,
) -> GResult<tokio_postgres::Statement> {
    if let Some(stmt) = cache.lock().map_err(|_| internal_err("prepared lock poisoned"))?.get(sql).cloned() {
        return Ok(stmt);
    }

    let stmt = client.prepare(sql).await.map_err(pg_err)?;
    let mut cache = cache.lock().map_err(|_| internal_err("prepared lock poisoned"))?;

    // Another task may have prepared the same SQL while we were waiting.
    if let Some(existing) = cache.get(sql).cloned() {
        return Ok(existing);
    }

    cache.insert(sql.to_owned(), stmt.clone());
    Ok(stmt)
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_id(lua: gmod::lua::State) -> i32 {
    match get_conn_id(lua, 1) {
        Ok(id) => { lua.push_number(id as f64); 1 }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_close(lua: gmod::lua::State) -> i32 {
    match get_conn_id(lua, 1) {
        Ok(id) => { remove(id); lua.push_boolean(true); 1 }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_is_closed(lua: gmod::lua::State) -> i32 {
    match get_conn_id(lua, 1) {
        Ok(id) => {
            let closed = match get(id) {
                Some(c) => c.client.client().is_closed(),
                None => true,
            };
            lua.push_boolean(closed);
            1
        }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_query(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let params = match crate::util::read_params(lua, 3) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let opts = crate::util::opt_table_options(lua, 4);
    let as_arrays = opts.get("as_arrays").and_then(|v| v.as_bool()).unwrap_or(false);
    let with_columns = opts.get("columns").and_then(|v| v.as_bool()).unwrap_or(false);
    push_conn_task_async(lua, id, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let refs = params_as_refs(&params);
        let rows = client.query(&sql, &refs).await.map_err(pg_err)?;
        if with_columns {
            let mut m = BTreeMap::new();
            m.insert("columns".into(), columns_value(&rows));
            m.insert("rows".into(), rows_to_value(rows, as_arrays));
            Ok(Value::Map(m))
        } else {
            Ok(rows_to_value(rows, as_arrays))
        }
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_exec(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let params = match crate::util::read_params(lua, 3) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_conn_task_async(lua, id, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let refs = params_as_refs(&params);
        let affected = client.execute(&sql, &refs).await.map_err(pg_err)?;
        let mut m = BTreeMap::new();
        m.insert("affected_rows".into(), Value::Integer(affected as i64));
        Ok(Value::Map(m))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_query_one(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let params = match crate::util::read_params(lua, 3) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_conn_task_async(lua, id, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let refs = params_as_refs(&params);
        let row = client.query_opt(&sql, &refs).await.map_err(pg_err)?;
        Ok(match row {
            Some(r) => row_to_value(&r),
            None => Value::Nil,
        })
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_ping(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        client.simple_query("SELECT 1").await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_begin(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        client.batch_execute("BEGIN").await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_commit(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        client.batch_execute("COMMIT").await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_rollback(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        client.batch_execute("ROLLBACK").await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_prepare(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let stmt = prepared_statement(client, &state.prepared, &sql).await?;
        Ok(Value::PreparedStatement(crate::value::PreparedStatementValue {
            conn_id: id,
            sql,
            stmt,
        }))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_clear_prepared(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let state = match get(id) { Some(state) => state, None => { lua.push_nil(); lua_err("connection handle is invalid or closed").push(lua); return 2; } };
    let mut prepared = match state.prepared.lock() { Ok(prepared) => prepared, Err(_) => { lua.push_nil(); internal_err("prepared lock poisoned").push(lua); return 2; } };
    prepared.clear();
    lua.push_boolean(true);
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_query_prepared(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let params = match crate::util::read_params(lua, 3) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_conn_task_async(lua, id, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let stmt = prepared_statement(client, &state.prepared, &sql).await?;
        let refs = params_as_refs(&params);
        let rows = match client.query(&stmt, &refs).await {
            Ok(rows) => rows,
            Err(error) if is_invalid_sql_statement_name(&error) => {
                remove_prepared(&state.prepared, &sql)?;
                drop(stmt);
                let stmt = prepared_statement(client, &state.prepared, &sql).await?;
                client.query(&stmt, &refs).await.map_err(pg_err)?
            }
            Err(error) => return Err(pg_err(error)),
        };
        Ok(rows_to_value(rows, false))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_exec_prepared(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let params = match crate::util::read_params(lua, 3) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_conn_task_async(lua, id, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let stmt = prepared_statement(client, &state.prepared, &sql).await?;
        let refs = params_as_refs(&params);
        let affected = match client.execute(&stmt, &refs).await {
            Ok(affected) => affected,
            Err(error) if is_invalid_sql_statement_name(&error) => {
                remove_prepared(&state.prepared, &sql)?;
                drop(stmt);
                let stmt = prepared_statement(client, &state.prepared, &sql).await?;
                client.execute(&stmt, &refs).await.map_err(pg_err)?
            }
            Err(error) => return Err(pg_err(error)),
        };
        let mut m = BTreeMap::new();
        m.insert("affected_rows".into(), Value::Integer(affected as i64));
        Ok(Value::Map(m))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_simple_query(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let messages = client.simple_query(&sql).await.map_err(pg_err)?;
        let mut out = Vec::new();
        for msg in messages {
            match msg {
                tokio_postgres::SimpleQueryMessage::Row(row) => {
                    let mut m = BTreeMap::new();
                    for col in row.columns() {
                        let name = col.name().to_string();
                        let val = row.get(col.name()).map(|s| Value::String(s.to_string())).unwrap_or(Value::Nil);
                        m.insert(name, val);
                    }
                    let mut wrap = BTreeMap::new();
                    wrap.insert("type".into(), Value::String("row".into()));
                    wrap.insert("data".into(), Value::Map(m));
                    out.push(Value::Map(wrap));
                }
                tokio_postgres::SimpleQueryMessage::CommandComplete(n) => {
                    let mut wrap = BTreeMap::new();
                    wrap.insert("type".into(), Value::String("command".into()));
                    wrap.insert("rows".into(), Value::Integer(n as i64));
                    out.push(Value::Map(wrap));
                }
                _ => {}
            }
        }
        Ok(Value::Array(out))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_batch(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        client.batch_execute(&sql).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

fn quote_ident_sql(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_listen(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let channel = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let sql = format!("LISTEN {}", quote_ident_sql(&channel));
        state.client.client().batch_execute(&sql).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_unlisten(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let channel = crate::util::opt_string(lua, 2);
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let sql = match channel {
            Some(ch) => format!("UNLISTEN {}", quote_ident_sql(&ch)),
            None => "UNLISTEN *".to_string(),
        };
        state.client.client().batch_execute(&sql).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_notify(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let channel = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let payload = crate::util::opt_string(lua, 3).unwrap_or_default();
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let sql = "SELECT pg_notify($1, $2)";
        state.client.client().execute(sql, &[&channel as &(dyn tokio_postgres::types::ToSql + Sync), &payload as &(dyn tokio_postgres::types::ToSql + Sync)]).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_poll_notifications(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    match take_notifications(id) {
        Ok(items) => { Value::Array(items).push(lua); 1 }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_savepoint(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let name = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let sql = format!("SAVEPOINT {}", quote_ident_sql(&name));
        state.client.client().batch_execute(&sql).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_release_savepoint(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let name = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let sql = format!("RELEASE SAVEPOINT {}", quote_ident_sql(&name));
        state.client.client().batch_execute(&sql).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_rollback_to(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let name = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let sql = format!("ROLLBACK TO SAVEPOINT {}", quote_ident_sql(&name));
        state.client.client().batch_execute(&sql).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_declare_cursor(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let name = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 3) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let params = match crate::util::read_params(lua, 4) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let q = format!("DECLARE {} CURSOR FOR {}", quote_ident_sql(&name), sql);
        let refs = params_as_refs(&params);
        client.batch_execute("BEGIN").await.map_err(pg_err).ok(); // no-op if already in tx
        client.query(&q, &refs).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_fetch_cursor(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let name = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let count = crate::util::opt_integer(lua, 3).unwrap_or(100);
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let q = format!("FETCH {} FROM {}", count, quote_ident_sql(&name));
        let rows = client.query(&q, &[]).await.map_err(pg_err)?;
        Ok(rows_to_value(rows, false))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_close_cursor(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let name = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let q = format!("CLOSE {}", quote_ident_sql(&name));
        client.batch_execute(&q).await.map_err(pg_err)?;
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_copy_out(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        use futures_util::StreamExt;
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let stream = state.client.client().copy_out(sql.as_str()).await.map_err(pg_err)?;
        let mut stream = std::pin::pin!(stream);
        let mut out: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.as_mut().next().await {
            let chunk = chunk.map_err(pg_err)?;
            out.extend_from_slice(&chunk);
        }
        match String::from_utf8(out.clone()) {
            Ok(s) => Ok(Value::String(s)),
            Err(_) => Ok(Value::Blob(out)),
        }
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_backend_pid(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let client = state.client.client();
        let row = client.query_one("SELECT pg_backend_pid()::int8 AS pid", &[]).await.map_err(pg_err)?;
        let pid: i64 = row.try_get("pid").map_err(pg_err)?;
        Ok(Value::Integer(pid))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_cancel_request(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let token = state.cancel_token.clone().ok_or_else(|| lua_err("cancel token not available"))?;
        match &state.cancel_connector {
            CancelConnector::NoTls => token.cancel_query(tokio_postgres::NoTls).await.map_err(pg_err)?,
            CancelConnector::Rustls(tls) => token.cancel_query(tls.clone()).await.map_err(pg_err)?,
        }
        Ok(Value::Bool(true))
    })
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn conn_copy_in(lua: gmod::lua::State) -> i32 {
    let id = match get_conn_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let sql = match crate::util::check_string(lua, 2) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let data = match crate::util::check_string(lua, 3) { Ok(v) => v, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    push_task_async(lua, move |_ctx| async move {
        use futures_util::SinkExt;
        let state = get(id).ok_or_else(|| lua_err("connection handle is invalid or closed"))?;
        let sink = state.client.client().copy_in(sql.as_str()).await.map_err(pg_err)?;
        let mut sink = std::pin::pin!(sink);
        sink.send(bytes::Bytes::from(data.into_bytes())).await.map_err(pg_err)?;
        let rows = sink.as_mut().finish().await.map_err(pg_err)?;
        let mut m = BTreeMap::new();
        m.insert("rows".into(), Value::Integer(rows as i64));
        Ok(Value::Map(m))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn invalid_sql_statement_name_is_detected_when_database_url_is_set() {
        let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else { return };
        let (client, connection) = tokio_postgres::connect(&database_url, tokio_postgres::NoTls)
            .await
            .expect("connect to TEST_DATABASE_URL");
        tokio::spawn(async move { let _ = connection.await; });

        let sql = "SELECT 1::int8";
        let stmt = client.prepare(sql).await.expect("prepare");
        client.batch_execute("DEALLOCATE ALL").await.expect("deallocate");
        let error = client.query(&stmt, &[]).await.expect_err("invalid prepared statement");
        assert!(is_invalid_sql_statement_name(&error));
    }

    #[tokio::test]
    async fn cancel_task_query_cancels_in_flight_query_when_database_url_is_set() {
        let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else { return };
        let (client, connection) = tokio_postgres::connect(&database_url, tokio_postgres::NoTls)
            .await
            .expect("connect to TEST_DATABASE_URL");
        tokio::spawn(async move { let _ = connection.await; });

        let conn_id = insert(client);
        let state = get(conn_id).expect("conn");
        let task_id = 424242u64;
        register_task_cancel(task_id, conn_id);

        let canceller = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            cancel_task_query(task_id);
        });

        let started = std::time::Instant::now();
        let result = state.client.client().query("SELECT pg_sleep(5)", &[]).await;
        let _ = canceller.await;
        assert!(result.is_err(), "pg_sleep query should be cancelled");
        assert!(started.elapsed() < std::time::Duration::from_secs(4), "query was not cancelled promptly");
        let _ = state.client.client().batch_execute("ROLLBACK").await;
        unregister_task_cancel(task_id);
        remove(conn_id);
    }

    #[tokio::test]
    async fn named_prepared_statement_query_exec_deallocate_when_database_url_is_set() {
        let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else { return };
        let (client, connection) = tokio_postgres::connect(&database_url, tokio_postgres::NoTls)
            .await
            .expect("connect to TEST_DATABASE_URL");
        tokio::spawn(async move { let _ = connection.await; });

        let cache = Mutex::new(BTreeMap::new());
        let sql = "SELECT $1::int4 + $2::int4 AS s".to_string();
        let stmt = prepared_statement(&client, &cache, &sql).await.expect("PREPARE");
        let left = 2i32;
        let right = 3i32;
        let row = client.query_one(&stmt, &[&left, &right]).await.expect("EXECUTE query");
        let sum: i32 = row.try_get("s").expect("sum");
        assert_eq!(sum, 5);

        let name = statement_name(&stmt).expect("statement name");
        let deallocate_sql = format!("DEALLOCATE {}", quote_ident_sql(&name));
        client.batch_execute(&deallocate_sql).await.expect("DEALLOCATE");
        cache.lock().unwrap().remove(&sql);
    }

    #[tokio::test]
    async fn prepared_statement_reuses_server_statement_when_database_url_is_set() {
        let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else { return };
        let (client, connection) = tokio_postgres::connect(&database_url, tokio_postgres::NoTls)
            .await
            .expect("connect to TEST_DATABASE_URL");
        tokio::spawn(async move { let _ = connection.await; });

        let cache = Mutex::new(BTreeMap::new());
        let sql = "SELECT $1::int8".to_string();
        let _first = prepared_statement(&client, &cache, &sql).await.expect("first prepare");
        let _second = prepared_statement(&client, &cache, &sql).await.expect("reuse prepare");

        let check_sql = "SELECT count(*)::int8 FROM pg_prepared_statements WHERE statement = $1";
        let row = client.query_one(check_sql, &[&sql]).await.expect("inspect prepared statements");
        let count: i64 = row.try_get(0).expect("count");
        assert_eq!(count, 1);
    }
}
