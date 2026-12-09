use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct PreparedStatementValue {
    pub conn_id: u64,
    pub sql: String,
    pub stmt: tokio_postgres::Statement,
}

#[derive(Clone, Debug)]
pub enum Value {
    Nil,
    Bool(bool),
    Number(f64),
    Integer(i64),
    String(String),
    Blob(Vec<u8>),
    Array(Vec<Value>),
    Map(BTreeMap<String, Value>),
    Conn(u64),
    PreparedStatement(PreparedStatementValue),
}

impl Value {
    pub fn map() -> BTreeMap<String, Value> {
        BTreeMap::new()
    }

    pub unsafe fn push(self, lua: gmod::lua::State) {
        match self {
            Value::Nil => lua.push_nil(),
            Value::Bool(v) => lua.push_boolean(v),
            Value::Number(v) => lua.push_number(v),
            Value::Integer(v) => {
                if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
                    lua.push_integer(v as isize);
                } else {
                    lua.push_number(v as f64);
                }
            }
            Value::String(v) => lua.push_string(&v),
            Value::Blob(v) => lua.push_binary_string(&v),
            Value::Array(items) => {
                lua.create_table(items.len() as i32, 0);
                for (i, item) in items.into_iter().enumerate() {
                    item.push(lua);
                    lua.raw_seti(-2, (i + 1) as i32);
                }
            }
            Value::Map(map) => {
                lua.create_table(0, map.len() as i32);
                for (k, v) in map {
                    lua.push_string(&k);
                    v.push(lua);
                    lua.set_table(-3);
                }
            }
            Value::Conn(id) => {
                crate::conn::push_conn_userdata(lua, id);
            }
            Value::PreparedStatement(v) => {
                crate::conn::push_prepared_userdata(lua, v);
            }
        }
    }
}

pub fn from_json(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Nil,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() { Value::Integer(i) }
            else if let Some(f) = n.as_f64() { Value::Number(f) }
            else { Value::Nil }
        }
        serde_json::Value::String(s) => Value::String(s),
        serde_json::Value::Array(arr) => Value::Array(arr.into_iter().map(from_json).collect()),
        serde_json::Value::Object(map) => {
            let mut out = std::collections::BTreeMap::new();
            for (k, v) in map { out.insert(k, from_json(v)); }
            Value::Map(out)
        }
    }
}

pub fn err_map(code: &str, class: Option<&str>, message: impl Into<String>) -> Value {
    let mut m = BTreeMap::new();
    m.insert("code".into(), Value::String(code.into()));
    if let Some(class) = class {
        m.insert("class".into(), Value::String(class.into()));
    }
    m.insert("message".into(), Value::String(message.into()));
    Value::Map(m)
}
