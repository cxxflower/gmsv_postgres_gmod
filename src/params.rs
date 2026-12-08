use postgres_types::{ToSql, Type, IsNull};
use std::error::Error;

#[derive(Clone, Debug)]
pub enum Param {
    Null,
    Bool(bool),
    I64(i64),
    F64(f64),
    Text(String),
    Bytes(Vec<u8>),
    Json(serde_json::Value),
}

impl ToSql for Param {
    fn to_sql(&self, ty: &Type, out: &mut bytes::BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self {
            Param::Null => Ok(IsNull::Yes),
            Param::Bool(v) => <bool as ToSql>::to_sql(v, ty, out),
            Param::I64(v) => {
                // adapt integer to target column type when possible
                match *ty {
                    Type::INT2 => {
                        let v = i16::try_from(*v).map_err(|_| "integer out of range for int2")?;
                        <i16 as ToSql>::to_sql(&v, ty, out)
                    }
                    Type::INT4 => {
                        let v = i32::try_from(*v).map_err(|_| "integer out of range for int4")?;
                        <i32 as ToSql>::to_sql(&v, ty, out)
                    }
                    Type::INT8 => <i64 as ToSql>::to_sql(v, ty, out),
                    Type::FLOAT4 => <f32 as ToSql>::to_sql(&(*v as f32), ty, out),
                    Type::FLOAT8 => <f64 as ToSql>::to_sql(&(*v as f64), ty, out),
                    Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => {
                        <String as ToSql>::to_sql(&v.to_string(), ty, out)
                    }
                    Type::JSON | Type::JSONB => {
                        let j = serde_json::Value::Number(serde_json::Number::from(*v));
                        <serde_json::Value as ToSql>::to_sql(&j, ty, out)
                    }
                    _ => <i64 as ToSql>::to_sql(v, ty, out),
                }
            }
            Param::F64(v) => match *ty {
                Type::FLOAT4 => <f32 as ToSql>::to_sql(&(*v as f32), ty, out),
                Type::FLOAT8 => <f64 as ToSql>::to_sql(v, ty, out),
                Type::INT2 => {
                    let vv = *v as i16;
                    <i16 as ToSql>::to_sql(&vv, ty, out)
                }
                Type::INT4 => {
                    let vv = *v as i32;
                    <i32 as ToSql>::to_sql(&vv, ty, out)
                }
                Type::INT8 => {
                    let vv = *v as i64;
                    <i64 as ToSql>::to_sql(&vv, ty, out)
                }
                Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => {
                    <String as ToSql>::to_sql(&v.to_string(), ty, out)
                }
                Type::JSON | Type::JSONB => {
                    let n = serde_json::Number::from_f64(*v).ok_or("invalid float for json")?;
                    <serde_json::Value as ToSql>::to_sql(&serde_json::Value::Number(n), ty, out)
                }
                _ => <f64 as ToSql>::to_sql(v, ty, out),
            },
            Param::Text(v) => match *ty {
                Type::JSON | Type::JSONB => {
                    let j: serde_json::Value = serde_json::from_str(v)?;
                    <serde_json::Value as ToSql>::to_sql(&j, ty, out)
                }
                Type::BYTEA => <Vec<u8> as ToSql>::to_sql(&v.as_bytes().to_vec(), ty, out),
                _ => <String as ToSql>::to_sql(v, ty, out),
            },
            Param::Bytes(v) => <Vec<u8> as ToSql>::to_sql(v, ty, out),
            Param::Json(v) => <serde_json::Value as ToSql>::to_sql(v, ty, out),
        }
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    postgres_types::to_sql_checked!();
}
