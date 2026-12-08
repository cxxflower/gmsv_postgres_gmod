use crate::value::{self, Value};
use std::collections::BTreeMap;

pub type GResult<T = Value> = Result<T, Value>;

pub fn lua_err(message: impl Into<String>) -> Value {
    value::err_map("invalid_argument", Some("invalid"), message)
}

pub fn internal_err(message: impl Into<String>) -> Value {
    value::err_map("internal", Some("internal"), message)
}

pub fn pg_err(e: tokio_postgres::Error) -> Value {
    let mut m = BTreeMap::new();
    let code = if e.as_db_error().is_some() {
        "db_error"
    } else if e.is_closed() {
        "connection_closed"
    } else {
        "postgres"
    };
    m.insert("code".into(), Value::String(code.into()));
    m.insert("class".into(), Value::String("postgres".into()));
    m.insert("message".into(), Value::String(e.to_string()));

    if let Some(db) = e.as_db_error() {
        m.insert("db_code".into(), Value::String(db.code().code().to_string()));
        m.insert("severity".into(), Value::String(db.severity().to_string()));
        if let Some(detail) = db.detail() {
            m.insert("detail".into(), Value::String(detail.to_string()));
        }
        if let Some(hint) = db.hint() {
            m.insert("hint".into(), Value::String(hint.to_string()));
        }
        if let Some(table) = db.table() {
            m.insert("table".into(), Value::String(table.to_string()));
        }
        if let Some(column) = db.column() {
            m.insert("column".into(), Value::String(column.to_string()));
        }
        if let Some(constraint) = db.constraint() {
            m.insert("constraint".into(), Value::String(constraint.to_string()));
        }
        if let Some(schema) = db.schema() {
            m.insert("schema".into(), Value::String(schema.to_string()));
        }
        if let Some(where_) = db.where_() {
            m.insert("where".into(), Value::String(where_.to_string()));
        }
    }

    Value::Map(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lua_err_shape() {
        let Value::Map(map) = lua_err("bad") else { panic!("map") };
        assert!(matches!(map.get("code"), Some(Value::String(s)) if s == "invalid_argument"));
        assert!(matches!(map.get("message"), Some(Value::String(s)) if s == "bad"));
    }

    #[test]
    fn internal_err_shape() {
        let Value::Map(map) = internal_err("boom") else { panic!("map") };
        assert!(matches!(map.get("code"), Some(Value::String(s)) if s == "internal"));
        assert!(matches!(map.get("message"), Some(Value::String(s)) if s == "boom"));
    }
}
