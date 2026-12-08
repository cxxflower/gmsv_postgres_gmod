#![allow(unsafe_op_in_unsafe_fn, dead_code)]

mod conn;
mod pool;
mod error;
mod params;
mod runtime;
mod task;
mod util;
mod value;

use error::pg_err;
use value::Value;

#[repr(C)]
struct NullUd(u8);

#[gmod::lua_function]
unsafe extern "C-unwind" fn null_tostring(lua: gmod::lua::State) -> i32 {
    lua.push_string("postgres.NULL");
    1
}

unsafe fn register_null(lua: gmod::lua::State) {
    lua.create_table(0, 1);
    lua.push_function(null_tostring);
    lua.set_field(-2, gmod::lua_string!("__tostring"));
    lua.push_value(-1);
    lua.set_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Null"));
    lua.pop();

    let _ = lua.new_userdata(NullUd(0), None);
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Null"));
    lua.set_metatable(-2);
    lua.set_field(-2, gmod::lua_string!("NULL"));
}

#[gmod::gmod13_open]
unsafe fn gmod13_open(lua: gmod::lua::State) -> i32 {
    lua.new_table();

    register_function(lua, "version", l_version);
    register_function(lua, "connect", l_connect);
    register_function(lua, "create_pool", l_create_pool);
    register_function(lua, "quote_ident", l_quote_ident);
    register_function(lua, "quote_literal", l_quote_literal);
    register_function(lua, "json_encode", l_json_encode);
    register_function(lua, "json_decode", l_json_decode);
    register_function(lua, "typed", l_typed);
    register_function(lua, "_drain", l_drain);
    register_null(lua);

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

fn make_rustls_config(root_cert_path: Option<&str>, client_cert_path: Option<&str>, client_key_path: Option<&str>) -> Result<rustls::ClientConfig, Value> {
    let mut root_store = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = root_cert_path {
        let pem = std::fs::read(path).map_err(|e| value::err_map("tls", Some("tls"), format!("failed to read root_cert: {e}")))?;
        let mut cursor = std::io::Cursor::new(pem);
        let certs: Vec<_> = rustls_pemfile::certs(&mut cursor).collect::<Result<Vec<_>, _>>()
            .map_err(|e| value::err_map("tls", Some("tls"), format!("failed to parse root_cert: {e}")))?;
        for cert in certs { root_store.add(cert).map_err(|e| value::err_map("tls", Some("tls"), format!("invalid root_cert: {e}")))?; }
    }
    let builder = rustls::ClientConfig::builder().with_root_certificates(root_store);
    let cfg = match (client_cert_path, client_key_path) {
        (None, None) => builder.with_no_client_auth(),
        (Some(cert_path), Some(key_path)) => {
            let cert_pem = std::fs::read(cert_path).map_err(|e| value::err_map("tls", Some("tls"), format!("failed to read client_cert: {e}")))?;
            let key_pem = std::fs::read(key_path).map_err(|e| value::err_map("tls", Some("tls"), format!("failed to read client_key: {e}")))?;
            let certs = rustls_pemfile::certs(&mut std::io::Cursor::new(cert_pem)).collect::<Result<Vec<_>, _>>()
                .map_err(|e| value::err_map("tls", Some("tls"), format!("failed to parse client_cert: {e}")))?;
            let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(key_pem))
                .map_err(|e| value::err_map("tls", Some("tls"), format!("failed to parse client_key: {e}")))?
                .ok_or_else(|| value::err_map("tls", Some("tls"), "client_key not found"))?;
            builder.with_client_auth_cert(certs, key)
                .map_err(|e| value::err_map("tls", Some("tls"), format!("invalid client cert/key: {e}")))?
        }
        _ => return Err(value::err_map("tls", Some("tls"), "client_cert and client_key must both be set")),
    };
    Ok(cfg)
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
        ctx.check_cancelled()?;
        let config: tokio_postgres::Config = connstr.parse().map_err(pg_err)?;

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

        let tls_mode = opts.get("tls").and_then(|v| v.as_str())
            .or_else(|| opts.get("ssl").and_then(|v| v.as_str()))
            .unwrap_or("disable")
            .to_ascii_lowercase();

        let state: std::sync::Arc<conn::ConnState> = match tls_mode.as_str() {
            "disable" | "off" | "false" | "0" => {
                let (client, connection) = config.connect(tokio_postgres::NoTls).await.map_err(pg_err)?;
                let cancel_token = Some(client.cancel_token());
                let cancel_connector = conn::CancelConnector::NoTls;
                let state = std::sync::Arc::new(conn::ConnState { client: conn::ClientKind::Direct(client), notifications: std::sync::Mutex::new(Vec::new()), cancel_token, cancel_connector });
                let h = state.clone();
                tokio::spawn(async move {
                    let mut conn = connection;
                    loop {
                        let msg = std::future::poll_fn(|cx| conn.poll_message(cx)).await;
                        match msg {
                            Some(Ok(tokio_postgres::AsyncMessage::Notification(n))) => {
                                let mut m = std::collections::BTreeMap::new();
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
                state
            }
            "require" | "on" | "true" | "1" | "prefer" => {
                let root_cert = opts.get("root_cert").and_then(|v| v.as_str()).map(|s| s.to_string());
                let client_cert = opts.get("client_cert").and_then(|v| v.as_str()).map(|s| s.to_string());
                let client_key = opts.get("client_key").and_then(|v| v.as_str()).map(|s| s.to_string());
                let tls = tokio_postgres_rustls::MakeRustlsConnect::new(make_rustls_config(root_cert.as_deref(), client_cert.as_deref(), client_key.as_deref())?);
                let cancel_connector = conn::CancelConnector::Rustls(tls.clone());
                let (client, connection) = config.connect(tls).await.map_err(pg_err)?;
                let cancel_token = Some(client.cancel_token());
                let state = std::sync::Arc::new(conn::ConnState { client: conn::ClientKind::Direct(client), notifications: std::sync::Mutex::new(Vec::new()), cancel_token, cancel_connector });
                let h = state.clone();
                tokio::spawn(async move {
                    let mut conn = connection;
                    loop {
                        let msg = std::future::poll_fn(|cx| conn.poll_message(cx)).await;
                        match msg {
                            Some(Ok(tokio_postgres::AsyncMessage::Notification(n))) => {
                                let mut m = std::collections::BTreeMap::new();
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
                state
            }
            other => {
                return Err(crate::value::err_map("invalid_argument", Some("invalid"), format!("unsupported tls mode: {other} (use disable/require)")));
            }
        };

        ctx.check_cancelled()?;
        let id = conn::insert_handle(state);
        Ok(Value::Conn(id))
    });

    task::push_task_userdata(lua, id);
    1
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn quote_literal(s: &str) -> String {
    // Standard SQL string literal; doubles single quotes.
    format!("'{}'", s.replace('\'', "''"))
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_create_pool(lua: gmod::lua::State) -> i32 {
    let connstr = match util::check_string(lua, 1) {
        Ok(v) => v,
        Err(e) => return push_error(lua, e),
    };
    let opts = util::opt_table_options(lua, 2);

    let mut config: tokio_postgres::Config = match connstr.parse() {
        Ok(c) => c,
        Err(e) => return push_error(lua, pg_err(e)),
    };
    if let Some(v) = opts.get("host").and_then(|v| v.as_str()) { config.host(v); }
    if let Some(v) = opts.get("port").and_then(|v| v.as_f64()) { config.port(v as u16); }
    if let Some(v) = opts.get("user").and_then(|v| v.as_str()) { config.user(v); }
    if let Some(v) = opts.get("password").and_then(|v| v.as_str()) { config.password(v); }
    if let Some(v) = opts.get("dbname").and_then(|v| v.as_str()) { config.dbname(v); }
    if let Some(v) = opts.get("application_name").and_then(|v| v.as_str()) { config.application_name(v); }
    if let Some(v) = opts.get("connect_timeout").and_then(|v| v.as_f64()) {
        config.connect_timeout(std::time::Duration::from_secs_f64(v.max(0.0)));
    }

    let max_size = opts.get("max_size").and_then(|v| v.as_f64()).unwrap_or(10.0).max(1.0) as usize;
    let tls_mode = opts.get("tls").and_then(|v| v.as_str())
        .or_else(|| opts.get("ssl").and_then(|v| v.as_str()))
        .unwrap_or("disable")
        .to_ascii_lowercase();

    let mgr_config = deadpool_postgres::ManagerConfig {
        recycling_method: deadpool_postgres::RecyclingMethod::Fast,
    };

    let pool = match tls_mode.as_str() {
        "disable" | "off" | "false" | "0" => {
            let mgr = deadpool_postgres::Manager::from_config(config, tokio_postgres::NoTls, mgr_config);
            deadpool_postgres::Pool::builder(mgr).max_size(max_size).build()
        }
        "require" | "on" | "true" | "1" | "prefer" => {
            let root_cert = opts.get("root_cert").and_then(|v| v.as_str()).map(|s| s.to_string());
            let client_cert = opts.get("client_cert").and_then(|v| v.as_str()).map(|s| s.to_string());
            let client_key = opts.get("client_key").and_then(|v| v.as_str()).map(|s| s.to_string());
            let tls_cfg = match make_rustls_config(root_cert.as_deref(), client_cert.as_deref(), client_key.as_deref()) { Ok(v) => v, Err(e) => return push_error(lua, e) };
            let tls = tokio_postgres_rustls::MakeRustlsConnect::new(tls_cfg);
            let mgr = deadpool_postgres::Manager::from_config(config, tls, mgr_config);
            deadpool_postgres::Pool::builder(mgr).max_size(max_size).build()
        }
        other => {
            return push_error(lua, value::err_map("invalid_argument", Some("invalid"), format!("unsupported tls mode: {other} (use disable/require)")));
        }
    };

    let pool = match pool {
        Ok(p) => p,
        Err(e) => return push_error(lua, value::err_map("pool", Some("pool"), e.to_string())),
    };

    let id = pool::insert(pool);
    pool::push_pool_userdata(lua, id);
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_quote_ident(lua: gmod::lua::State) -> i32 {
    let s = match util::check_string(lua, 1) { Ok(v) => v, Err(e) => return push_error(lua, e) };
    lua.push_string(&quote_ident(&s));
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_quote_literal(lua: gmod::lua::State) -> i32 {
    let s = match util::check_string(lua, 1) { Ok(v) => v, Err(e) => return push_error(lua, e) };
    lua.push_string(&quote_literal(&s));
    1
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_json_encode(lua: gmod::lua::State) -> i32 {
    let v = match util::lua_value_to_json(lua, 1, 0) {
        Ok(v) => v,
        Err(e) => return push_error(lua, e),
    };
    match serde_json::to_string(&v) {
        Ok(s) => { lua.push_string(&s); 1 }
        Err(e) => push_error(lua, value::err_map("json", Some("invalid"), e.to_string())),
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_json_decode(lua: gmod::lua::State) -> i32 {
    let s = match util::check_string(lua, 1) { Ok(v) => v, Err(e) => return push_error(lua, e) };
    match serde_json::from_str::<serde_json::Value>(&s) {
        Ok(v) => { value::from_json(v).push(lua); 1 }
        Err(e) => push_error(lua, value::err_map("json", Some("invalid"), e.to_string())),
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn l_typed(lua: gmod::lua::State) -> i32 {
    let ty = match util::check_string(lua, 1) { Ok(v) => v, Err(e) => return push_error(lua, e) };
    // return { __pg_type = ty, value = arg2 }
    lua.create_table(0, 2);
    lua.push_string(&ty);
    lua.set_field(-2, gmod::lua_string!("__pg_type"));
    lua.push_value(2);
    lua.set_field(-2, gmod::lua_string!("value"));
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_ident_escapes_quotes() {
        assert_eq!(quote_ident("user"), "\"user\"");
        assert_eq!(quote_ident("weird\"name"), "\"weird\"\"name\"");
    }

    #[test]
    fn quote_literal_escapes_single_quotes() {
        assert_eq!(quote_literal("hello"), "'hello'");
        assert_eq!(quote_literal("o'clock"), "'o''clock'");
    }
}
