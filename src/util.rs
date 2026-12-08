use std::collections::BTreeMap;

use crate::error::lua_err;
use crate::value::Value;

pub unsafe fn check_string(lua: gmod::lua::State, index: i32) -> Result<String, Value> {
    if lua.is_none_or_nil(index) {
        return Err(lua_err(format!("argument #{index} must be a string")));
    }
    match lua.get_string(index) {
        Some(s) => Ok(s.into_owned()),
        None => Err(lua_err(format!("argument #{index} must be a string"))),
    }
}

pub unsafe fn opt_string(lua: gmod::lua::State, index: i32) -> Option<String> {
    if lua.is_none_or_nil(index) {
        return None;
    }
    lua.get_string(index).map(|s| s.into_owned())
}

pub unsafe fn opt_bool(lua: gmod::lua::State, index: i32) -> Option<bool> {
    if lua.is_none_or_nil(index) {
        return None;
    }
    if lua.is_boolean(index) || lua.lua_type(index) == 1 {
        return Some(lua.get_boolean(index));
    }
    None
}

pub unsafe fn opt_integer(lua: gmod::lua::State, index: i32) -> Option<i64> {
    if lua.is_none_or_nil(index) {
        return None;
    }
    Some(lua.to_number(index) as i64)
}

pub unsafe fn opt_callback(lua: gmod::lua::State, index: i32) -> Option<i32> {
    if lua.is_function(index) {
        lua.push_value(index);
        return Some(lua.reference());
    }
    None
}

#[derive(Clone, Debug, Default)]
pub struct Opts {
    map: BTreeMap<String, OptValue>,
}

#[derive(Clone, Debug)]
pub enum OptValue {
    Bool(bool),
    Number(f64),
    String(String),
    Table(BTreeMap<String, OptValue>),
    Array(Vec<OptValue>),
}

impl Opts {
    pub fn get(&self, key: &str) -> Option<&OptValue> {
        self.map.get(key)
    }
}

impl OptValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            OptValue::String(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            OptValue::Bool(b) => Some(*b),
            _ => None,
        }
    }
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            OptValue::Number(n) => Some(*n),
            _ => None,
        }
    }
    pub fn as_array(&self) -> Option<&Vec<OptValue>> {
        match self {
            OptValue::Array(v) => Some(v),
            _ => None,
        }
    }
    pub fn as_table(&self) -> Option<&BTreeMap<String, OptValue>> {
        match self {
            OptValue::Table(t) => Some(t),
            _ => None,
        }
    }
}

pub unsafe fn opt_table_options(lua: gmod::lua::State, index: i32) -> Opts {
    let mut opts = Opts {
        map: BTreeMap::new(),
    };
    if !lua.is_table(index) {
        return opts;
    }
    read_table_into(lua, index, &mut opts.map, 0);
    opts
}

unsafe fn read_table_into(lua: gmod::lua::State, index: i32, out: &mut BTreeMap<String, OptValue>, depth: i32) {
    if depth > 8 {
        return;
    }
    let abs = abs_index(lua, index);
    lua.push_nil();
    while lua.next(abs) != 0 {
        let key = if lua.lua_type(-2) == 4 {
            lua.get_string(-2).map(|s| s.into_owned())
        } else if lua.lua_type(-2) == 3 {
            Some(lua.to_number(-2).to_string())
        } else {
            None
        };
        if let Some(key) = key {
            if let Some(val) = read_value(lua, -1, depth) {
                out.insert(key, val);
            }
        }
        lua.pop();
    }
}

unsafe fn abs_index(lua: gmod::lua::State, index: i32) -> i32 {
    if index > 0 || index <= gmod::lua::LUA_REGISTRYINDEX {
        index
    } else {
        lua.get_top() + index + 1
    }
}

unsafe fn read_value(lua: gmod::lua::State, index: i32, depth: i32) -> Option<OptValue> {
    let t = lua.lua_type(index);
    match t {
        0 => None,
        1 => Some(OptValue::Bool(lua.get_boolean(index))),
        3 => Some(OptValue::Number(lua.to_number(index))),
        4 => lua.get_string(index).map(|s| OptValue::String(s.into_owned())),
        5 => {
            if is_array_table(lua, index) {
                Some(OptValue::Array(read_array(lua, index, depth)))
            } else {
                let mut m = BTreeMap::new();
                read_table_into(lua, index, &mut m, depth + 1);
                Some(OptValue::Table(m))
            }
        }
        _ => None,
    }
}

unsafe fn table_max_int_key(lua: gmod::lua::State, index: i32) -> usize {
    let abs = abs_index(lua, index);
    let mut maxn: usize = 0;
    lua.push_nil();
    while lua.next(abs) != 0 {
        if lua.lua_type(-2) == 3 {
            let n = lua.to_number(-2);
            if n >= 1.0 && n.fract() == 0.0 {
                let i = n as usize;
                if i > maxn { maxn = i; }
            }
        }
        lua.pop();
    }
    maxn
}

unsafe fn is_array_table(lua: gmod::lua::State, index: i32) -> bool {
    let abs = abs_index(lua, index);
    let mut maxn: usize = 0;
    let mut count: usize = 0;
    lua.push_nil();
    while lua.next(abs) != 0 {
        match lua.lua_type(-2) {
            4 => {
                lua.pop_n(2);
                return false;
            }
            3 => {
                let n = lua.to_number(-2);
                if n >= 1.0 && n.fract() == 0.0 {
                    let i = n as usize;
                    if i > maxn { maxn = i; }
                    count += 1;
                } else {
                    // non-integer numeric key => treat as map
                    lua.pop_n(2);
                    return false;
                }
            }
            _ => {
                lua.pop_n(2);
                return false;
            }
        }
        lua.pop();
    }
    count > 0 && count == maxn
}

unsafe fn read_array(lua: gmod::lua::State, index: i32, depth: i32) -> Vec<OptValue> {
    let abs = abs_index(lua, index);
    let len = table_max_int_key(lua, abs);
    let mut out = Vec::with_capacity(len);
    for i in 1..=len {
        lua.raw_geti(abs, i as i32);
        let v = read_value(lua, -1, depth + 1).unwrap_or(OptValue::String("null".into()));
        out.push(v);
        lua.pop();
    }
    out
}

unsafe fn is_null_sentinel(lua: gmod::lua::State, index: i32) -> bool {
    if lua.lua_type(index) != 7 { // userdata
        return false;
    }
    if lua.get_metatable(index) == 0 {
        return false;
    }
    lua.get_field(gmod::lua::LUA_REGISTRYINDEX, gmod::lua_string!("gmsv_postgres.Null"));
    let eq = lua.equal(-1, -2);
    lua.pop_n(2);
    eq
}

pub unsafe fn read_params(lua: gmod::lua::State, index: i32) -> Result<Vec<crate::params::Param>, Value> {
    if lua.is_none_or_nil(index) {
        return Ok(Vec::new());
    }
    if !lua.is_table(index) {
        return Err(lua_err("params must be a table (array)"));
    }
    let abs = abs_index(lua, index);
    let len = table_max_int_key(lua, abs);
    let mut out = Vec::with_capacity(len);
    for i in 1..=len {
        lua.raw_geti(abs, i as i32);
        let p = read_param_value(lua, -1)?;
        out.push(p);
        lua.pop();
    }
    Ok(out)
}

unsafe fn read_typed_param(lua: gmod::lua::State, index: i32) -> Option<Result<crate::params::Param, Value>> {
    use crate::params::Param;
    if lua.lua_type(index) != 5 { return None; }
    let abs = abs_index(lua, index);

    // { __pg_type = "...", value = ... }
    lua.get_field(abs, gmod::lua_string!("__pg_type"));
    let has_type = lua.lua_type(-1) == 4;
    let ty = if has_type { lua.get_string(-1).map(|s| s.into_owned()) } else { None };
    lua.pop();

    if !has_type { return None; }
    let ty = ty.unwrap_or_default().to_lowercase();

    lua.get_field(abs, gmod::lua_string!("value"));
    let val_idx = lua.get_top();
    let res = (|| -> Result<Param, Value> {
        match ty.as_str() {
            "null" => Ok(Param::Null),
            "bool" | "boolean" => {
                let v = lua.lua_type(val_idx) == 1 && lua.get_boolean(val_idx);
                Ok(Param::Bool(v))
            }
            "int2" | "smallint" | "int4" | "int" | "integer" | "int8" | "bigint" => {
                let n = lua.to_number(val_idx);
                Ok(Param::I64(n as i64))
            }
            "float4" | "real" | "float8" | "double" | "double precision" | "numeric" => {
                Ok(Param::F64(lua.to_number(val_idx)))
            }
            "text" | "varchar" | "string" => {
                Ok(Param::Text(lua.get_string(val_idx).map(|s| s.into_owned()).unwrap_or_default()))
            }
            "bytea" | "bytes" => {
                Ok(Param::Bytes(lua.get_string(val_idx).map(|s| s.as_bytes().to_vec()).unwrap_or_default()))
            }
            "json" | "jsonb" => {
                let json = lua_value_to_json(lua, val_idx, 0)?;
                Ok(Param::Json(json))
            }
            _ => Err(lua_err(format!("unsupported __pg_type: {ty}"))),
        }
    })();
    lua.pop();
    Some(res)
}

unsafe fn read_param_value(lua: gmod::lua::State, index: i32) -> Result<crate::params::Param, Value> {
    use crate::params::Param;
    let t = lua.lua_type(index);
    if t == 7 && is_null_sentinel(lua, index) {
        return Ok(Param::Null);
    }
    if t == 5 {
        if let Some(r) = read_typed_param(lua, index) {
            return r;
        }
    }
    Ok(match t {
        0 => Param::Null, // nil
        1 => Param::Bool(lua.get_boolean(index)),
        3 => {
            let n = lua.to_number(index);
            if n.is_finite() && (n.fract() == 0.0) && n >= (i64::MIN as f64) && n <= (i64::MAX as f64) {
                let i = n as i64;
                if (i as f64) == n { Param::I64(i) } else { Param::F64(n) }
            } else {
                Param::F64(n)
            }
        }
        4 => {
            Param::Text(lua.get_string(index).map(|s| s.into_owned()).unwrap_or_default())
        }
        5 => {
            let json = lua_table_to_json(lua, index, 0)?;
            Param::Json(json)
        }
        _ => Param::Null,
    })
}

pub unsafe fn lua_table_to_json(lua: gmod::lua::State, index: i32, depth: i32) -> Result<serde_json::Value, Value> {
    if depth > 16 {
        return Err(lua_err("table nesting too deep"));
    }
    let abs = abs_index(lua, index);
    if is_array_table(lua, abs) {
        let len = table_max_int_key(lua, abs);
        let mut arr = Vec::with_capacity(len);
        for i in 1..=len {
            lua.raw_geti(abs, i as i32);
            arr.push(lua_value_to_json(lua, -1, depth + 1)?);
            lua.pop();
        }
        Ok(serde_json::Value::Array(arr))
    } else {
        let mut map = serde_json::Map::new();
        lua.push_nil();
        while lua.next(abs) != 0 {
            let key = match lua.lua_type(-2) {
                4 => lua.get_string(-2).map(|s| s.into_owned()).unwrap_or_default(),
                3 => {
                    let n = lua.to_number(-2);
                    if (n as i64 as f64) == n { (n as i64).to_string() } else { n.to_string() }
                }
                _ => { lua.pop(); continue; }
            };
            let val = lua_value_to_json(lua, -1, depth + 1)?;
            map.insert(key, val);
            lua.pop();
        }
        Ok(serde_json::Value::Object(map))
    }
}

pub unsafe fn lua_value_to_json(lua: gmod::lua::State, index: i32, depth: i32) -> Result<serde_json::Value, Value> {
    Ok(match lua.lua_type(index) {
        0 => serde_json::Value::Null,
        1 => serde_json::Value::Bool(lua.get_boolean(index)),
        3 => {
            let n = lua.to_number(index);
            if n.is_finite() && n.fract() == 0.0 && (n as i64 as f64) == n {
                serde_json::Value::Number(serde_json::Number::from(n as i64))
            } else if let Some(num) = serde_json::Number::from_f64(n) {
                serde_json::Value::Number(num)
            } else {
                serde_json::Value::Null
            }
        }
        4 => serde_json::Value::String(lua.get_string(index).map(|s| s.into_owned()).unwrap_or_default()),
        5 => lua_table_to_json(lua, index, depth)?,
        _ => serde_json::Value::Null,
    })
}
