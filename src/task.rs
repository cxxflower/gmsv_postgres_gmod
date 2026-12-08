use crate::runtime::{self, TaskStatus};
use crate::value::Value;

#[repr(C)]
struct TaskUserData {
    id: u64,
}

unsafe fn ensure_task_metatable(lua: gmod::lua::State) {
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Task"));
    if lua.is_table(-1) { lua.pop(); return; }
    lua.pop();
    lua.create_table(0, 4);

    lua.push_function(task_tostring);
    lua.set_field(-2, gmod::lua_string!("__tostring"));

    lua.push_function(task_gc);
    lua.set_field(-2, gmod::lua_string!("__gc"));

    lua.create_table(0, 8);
    push_method(lua, c"id", task_id);
    push_method(lua, c"poll", task_poll);
    push_method(lua, c"cancel", task_cancel);
    push_method(lua, c"progress", task_progress);
    push_method(lua, c"is_done", task_is_done);
    lua.set_field(-2, gmod::lua_string!("__index"));

    lua.set_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Task"));
}

pub unsafe fn push_task_userdata(lua: gmod::lua::State, id: u64) {
    ensure_task_metatable(lua);
    let _ptr = lua.new_userdata(TaskUserData { id }, None);
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Task"));
    lua.set_metatable(-2);
}

unsafe fn get_task_id(lua: gmod::lua::State) -> Result<u64, Value> {
    let ptr = lua.to_userdata(1) as *mut TaskUserData;
    if ptr.is_null() {
        return Err(crate::error::lua_err("expected Task userdata"));
    }
    Ok((*ptr).id)
}

unsafe fn push_method(lua: gmod::lua::State, name: &std::ffi::CStr, f: gmod::lua::LuaFunction) {
    lua.push_function(f);
    lua.set_field(-2, name.as_ptr());
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn task_tostring(lua: gmod::lua::State) -> i32 {
    match get_task_id(lua) {
        Ok(id) => { lua.push_string(&format!("Task({id})")); 1 }
        Err(_) => { lua.push_string("Task(invalid)"); 1 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn task_gc(lua: gmod::lua::State) -> i32 {
    if let Ok(id) = get_task_id(lua) {
        if let Some(cb_ref) = runtime::remove_task(id) {
            lua.dereference(cb_ref);
        }
    }
    0
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn task_id(lua: gmod::lua::State) -> i32 {
    match get_task_id(lua) {
        Ok(id) => { lua.push_number(id as f64); 1 }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn task_is_done(lua: gmod::lua::State) -> i32 {
    match get_task_id(lua) {
        Ok(id) => {
            let done = !matches!(runtime::poll(id), Some(TaskStatus::Pending) | None);
            lua.push_boolean(done);
            1
        }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn task_cancel(lua: gmod::lua::State) -> i32 {
    match get_task_id(lua) {
        Ok(id) => { lua.push_boolean(runtime::cancel(id)); 1 }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn task_progress(lua: gmod::lua::State) -> i32 {
    match get_task_id(lua) {
        Ok(id) => {
            let items = runtime::take_progress(id);
            Value::Array(items).push(lua);
            1
        }
        Err(e) => { lua.push_nil(); e.push(lua); 2 }
    }
}

#[gmod::lua_function]
unsafe extern "C-unwind" fn task_poll(lua: gmod::lua::State) -> i32 {
    let id = match get_task_id(lua) {
        Ok(id) => id,
        Err(e) => { lua.push_nil(); e.push(lua); return 2; }
    };
    match runtime::take(id) {
        Some(TaskStatus::Pending) => {
            lua.push_string("pending");
            1
        }
        Some(TaskStatus::Ok(v)) => {
            lua.push_string("ok");
            v.push(lua);
            2
        }
        Some(TaskStatus::Err(e)) => {
            lua.push_string("error");
            e.push(lua);
            2
        }
        Some(TaskStatus::Cancelled) => {
            lua.push_string("cancelled");
            crate::value::err_map("cancelled", Some("task"), "task cancelled").push(lua);
            2
        }
        None => {
            lua.push_string("gone");
            lua.push_nil();
            2
        }
    }
}
