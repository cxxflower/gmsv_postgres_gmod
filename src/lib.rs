#![allow(unsafe_op_in_unsafe_fn, dead_code)]

mod conn;
mod error;
mod params;
mod runtime;
mod task;
mod util;
mod value;

use error::pg_err;
use value::Value;

#[gmod::gmod13_open]
unsafe fn gmod13_open(lua: gmod::lua::State) -> i32 {
    lua.new_table();

    register_function(lua, "version", l_version);
    register_function(lua, "connect", l_connect);
    register_function(lua, "_drain", l_drain);

    lua.set_global(gmod::lua_string!("postgres"));

    register_think_hook(lua);
    0
}

#[gmod::gmod13_close]
unsafe fn gmod13_close(_lua: gmod::lua::State) -> i32 {
    runtime::shutdown();
    0
}

unsafe fn register_function(lua: gmod::lua::State, name: &str, f: unsafe extern "C-unwind" fn(gmod::lua::State) -> i32) {
    lua.push_function(f);
    let cname = std::ffi::CString::new(name).unwrap();
    lua.set_field(-2, cname.as_ptr());
}

unsafe fn register_think_hook(lua: gmod::lua::State) {
    lua.get_global(gmod::lua_string!("hook"));
    if !lua.is_table(-1) {
        lua.pop();
        return;
    }
    lua.get_field(-1, gmod::lua_string!("Add"));
    if !lua.is_function(-1) {
        lua.pop_n(2);
        return;
    }
    lua.push_string("Think");
    lua.push_string("gmsv_postgres_drain");
    lua.get_global(gmod::lua_string!("postgres"));
    if lua.is_table(-1) {
        lua.get_field(-1, gmod::lua_string!("_drain"));
        lua.remove(-2);
    } else {
        lua.pop();
        lua.push_nil();
    }
    if lua.pcall_ignore(3, 0) {}
    lua.pop();
}

unsafe fn push_error(lua: gmod::lua::State, e: Value) -> i32 {
    lua.push_nil();
    e.push(lua);
    2
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_version(lua: gmod::lua::State) -> i32 {
    let mut m = std::collections::BTreeMap::new();
    m.insert("module".into(), Value::String(env!("CARGO_PKG_VERSION").to_string()));
    m.insert("driver".into(), Value::String("tokio-postgres".to_string()));
    Value::Map(m).push(lua);
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_connect(lua: gmod::lua::State) -> i32 {
    let connstr = match util::check_string(lua, 1) {
        Ok(v) => v,
        Err(e) => return push_error(lua, e),
    };
    let opts = util::opt_table_options(lua, 2);
    let callback = util::opt_callback(lua, 2).or_else(|| util::opt_callback(lua, 3));

    let id = runtime::submit(callback, move |ctx| async move {
        ctx.check_cancelled().map_err(|e| e)?;
        let config: tokio_postgres::Config = connstr.parse().map_err(|e: tokio_postgres::Error| pg_err(e))?;

        // opts can override common fields
        let mut config = config;
        if let Some(v) = opts.get("host").and_then(|v| v.as_str()) { config.host(v); }
        if let Some(v) = opts.get("port").and_then(|v| v.as_f64()) { config.port(v as u16); }
        if let Some(v) = opts.get("user").and_then(|v| v.as_str()) { config.user(v); }
        if let Some(v) = opts.get("password").and_then(|v| v.as_str()) { config.password(v); }
        if let Some(v) = opts.get("dbname").and_then(|v| v.as_str()) { config.dbname(v); }
        if let Some(v) = opts.get("application_name").and_then(|v| v.as_str()) { config.application_name(v); }
        if let Some(v) = opts.get("connect_timeout").and_then(|v| v.as_f64()) {
            config.connect_timeout(std::time::Duration::from_secs_f64(v.max(0.0)));
        }

        let (client, connection) = config.connect(tokio_postgres::NoTls).await.map_err(pg_err)?;

        // Drive the connection in background.
        tokio::spawn(async move {
            if let Err(_e) = connection.await {
                // Connection closed/error; queries will fail on client side.
            }
        });

        ctx.check_cancelled().map_err(|e| e)?;
        let id = conn::insert(client);
        Ok(Value::Conn(id))
    });

    task::push_task_userdata(lua, id);
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_drain(lua: gmod::lua::State) -> i32 {
    let items = runtime::drain_completions();
    for (_id, res, cb) in items {
        if let Some(cb_ref) = cb {
            lua.from_reference(cb_ref);
            if lua.is_function(-1) {
                match res {
                    Ok(v) => { v.push(lua); lua.push_nil(); }
                    Err(e) => { lua.push_nil(); e.push(lua); }
                }
                let _ = lua.pcall_ignore(2, 0);
            } else {
                lua.pop();
            }
            lua.dereference(cb_ref);
        }
    }
    0
}
