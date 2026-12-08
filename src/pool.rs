use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::error::lua_err;
use crate::value::Value;

pub type PoolHandle = Arc<deadpool_postgres::Pool>;

struct PoolRegistry {
    next_id: AtomicU64,
    map: Mutex<BTreeMap<u64, PoolHandle>>,
}

static POOLS: OnceLock<PoolRegistry> = OnceLock::new();

fn reg() -> &'static PoolRegistry {
    POOLS.get_or_init(|| PoolRegistry { next_id: AtomicU64::new(1), map: Mutex::new(BTreeMap::new()) })
}

pub fn insert(pool: deadpool_postgres::Pool) -> u64 {
    let r = reg();
    let id = r.next_id.fetch_add(1, Ordering::Relaxed);
    r.map.lock().unwrap().insert(id, Arc::new(pool));
    id
}

pub fn get(id: u64) -> Option<PoolHandle> { reg().map.lock().unwrap().get(&id).cloned() }
pub fn remove(id: u64) { reg().map.lock().unwrap().remove(&id); }

#[repr(C)]
struct PoolUserData { id: u64 }

unsafe fn ensure_pool_metatable(lua: gmod::lua::State) {
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Pool"));
    if lua.is_table(-1) { lua.pop(); return; }
    lua.pop();
    lua.create_table(0, 4);
    lua.push_function(pool_gc); lua.set_field(-2, gmod::lua_string!("__gc"));
    lua.push_function(pool_tostring); lua.set_field(-2, gmod::lua_string!("__tostring"));
    lua.create_table(0, 8);
    push_method(lua, c"id", pool_id);
    push_method(lua, c"acquire", pool_acquire);
    push_method(lua, c"status", pool_status);
    push_method(lua, c"close", pool_close);
    lua.set_field(-2, gmod::lua_string!("__index"));
    lua.set_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Pool"));
}

pub unsafe fn push_pool_userdata(lua: gmod::lua::State, id: u64) {
    ensure_pool_metatable(lua);
    let _ = lua.new_userdata(PoolUserData { id }, None);
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Pool"));
    lua.set_metatable(-2);
}

unsafe fn get_pool_id(lua: gmod::lua::State, index: i32) -> Result<u64, Value> {
    let ptr = lua.to_userdata(index) as *mut PoolUserData;
    if ptr.is_null() { return Err(lua_err("expected Pool userdata")); }
    Ok((*ptr).id)
}

unsafe fn push_method(lua: gmod::lua::State, name: &std::ffi::CStr, f: gmod::lua::LuaFunction) {
    lua.push_function(f);
    lua.set_field(-2, name.as_ptr());
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_gc(lua: gmod::lua::State) -> i32 {
    if let Ok(id) = get_pool_id(lua, 1) { remove(id); }
    0
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_tostring(lua: gmod::lua::State) -> i32 {
    match get_pool_id(lua, 1) {
        Ok(id) => { lua.push_string(&format!("Pool({id})")); 1 }
        Err(_) => { lua.push_string("Pool(invalid)"); 1 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_id(lua: gmod::lua::State) -> i32 {
    match get_pool_id(lua, 1) {
        Ok(id) => { lua.push_number(id as f64); 1 }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_close(lua: gmod::lua::State) -> i32 {
    match get_pool_id(lua, 1) {
        Ok(id) => { remove(id); lua.push_boolean(true); 1 }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_status(lua: gmod::lua::State) -> i32 {
    let id = match get_pool_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let pool = match get(id) { Some(p) => p, None => { lua.push_nil(); lua_err("pool is invalid or closed").push(lua); return 2; } };
    let st = pool.status();
    let mut m = BTreeMap::new();
    m.insert("max_size".into(), Value::Integer(st.max_size as i64));
    m.insert("size".into(), Value::Integer(st.size as i64));
    m.insert("available".into(), Value::Integer(st.available as i64));
    m.insert("waiting".into(), Value::Integer(st.waiting as i64));
    Value::Map(m).push(lua);
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn pool_acquire(lua: gmod::lua::State) -> i32 {
    let id = match get_pool_id(lua, 1) { Ok(id) => id, Err(e) => { lua.push_nil(); e.push(lua); return 2; } };
    let callback = crate::util::opt_callback(lua, 2);
    let task_id = crate::runtime::submit(callback, move |ctx| async move {
        ctx.check_cancelled()?;
        let pool = get(id).ok_or_else(|| lua_err("pool is invalid or closed"))?;
        let client = pool.get().await.map_err(|e| crate::value::err_map("pool", Some("pool"), e.to_string()))?;
        let cancel_token = Some(client.cancel_token());
        let state = std::sync::Arc::new(crate::conn::ConnState {
            client: crate::conn::ClientKind::Pooled(client),
            notifications: std::sync::Mutex::new(Vec::new()),
            cancel_token,
            cancel_connector: crate::conn::CancelConnector::NoTls,
        });
        let cid = crate::conn::insert_handle(state);
        Ok(Value::Conn(cid))
    });
    crate::task::push_task_userdata(lua, task_id);
    1
}
