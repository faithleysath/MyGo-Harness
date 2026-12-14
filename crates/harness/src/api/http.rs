use axum::{
    body::Bytes,
    extract::{FromRequest, FromRequestParts, OptionalFromRequest, Request},
    http::{StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use serde::{Serialize, de::DeserializeOwned};
use std::fmt;

mod response;
use crate::Error;
pub(crate) use response::{ApiError, ErrorBody};
pub(crate) type ApiResult<T> = Result<T, ApiError>;
use response::json_into_response;

/// Lean JSON extractor/responder replacing `axum::Json` (avoids `serde_path_to_error` monomorphization).
#[derive(Debug, Clone, Copy, Default)]
pub struct Json<T>(pub T);

impl<T> std::ops::Deref for Json<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for Json<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

pub(crate) fn is_json_content_type(headers: &axum::http::HeaderMap) -> bool {
    let Some(raw) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let essence = raw.split(';').next().unwrap_or("").trim();
    let Some((ty, sub)) = essence.split_once('/') else {
        return false;
    };
    ty.eq_ignore_ascii_case("application")
        && (sub.eq_ignore_ascii_case("json")
            || sub.len() > 5 && sub[sub.len() - 5..].eq_ignore_ascii_case("+json"))
}

#[inline(never)]
async fn read_json_body(req: Request) -> std::result::Result<Bytes, Box<Response>> {
    if !is_json_content_type(req.headers()) {
        return Err(Box::new(
            ApiError(Error::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Expected request with `Content-Type: application/json`".into(),
            ))
            .into_response(),
        ));
    }
    Bytes::from_request(req, &())
        .await
        .map_err(|err| Box::new(err.into_response()))
}

#[inline(never)]
async fn read_optional_json_body(
    req: Request,
) -> std::result::Result<Option<Bytes>, Box<Response>> {
    if !req.headers().contains_key(header::CONTENT_TYPE) {
        return Ok(None);
    }
    let bytes = read_json_body(req).await?;
    Ok((!bytes.is_empty()).then_some(bytes))
}

#[inline(never)]
fn json_decode_err(err: serde_json::Error) -> Box<Response> {
    let status = if err.is_data() {
        StatusCode::UNPROCESSABLE_ENTITY
    } else {
        StatusCode::BAD_REQUEST
    };
    Box::new(
        ApiError(Error::new(
            status,
            format!("Failed to deserialize the JSON body: {err}"),
        ))
        .into_response(),
    )
}

fn decode_json_bytes<T: DeserializeOwned>(bytes: &[u8]) -> std::result::Result<T, Box<Response>> {
    serde_json::from_slice(bytes).map_err(json_decode_err)
}

impl<T, S> FromRequest<S> for Json<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(req: Request, _state: &S) -> std::result::Result<Self, Self::Rejection> {
        let bytes = read_json_body(req).await.map_err(|e| *e)?;
        Ok(Self(decode_json_bytes(&bytes).map_err(|e| *e)?))
    }
}

/// Opt in only where positional struct decoding is not part of the HTTP contract.
pub(crate) struct JsonObject<T>(pub T);
impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for JsonObject<T> {
    type Rejection = Response;
    async fn from_request(req: Request, _state: &S) -> std::result::Result<Self, Self::Rejection> {
        let bytes = read_json_body(req).await.map_err(|e| *e)?;
        if !bytes.trim_ascii_start().starts_with(b"{") {
            return Err(ApiError(Error::bad("expected a JSON object")).into_response());
        }
        Ok(Self(decode_json_bytes(&bytes).map_err(|e| *e)?))
    }
}

impl<T, S> OptionalFromRequest<S> for Json<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(
        req: Request,
        _state: &S,
    ) -> std::result::Result<Option<Self>, Self::Rejection> {
        match read_optional_json_body(req).await.map_err(|e| *e)? {
            Some(bytes) => Ok(Some(Self(decode_json_bytes(&bytes).map_err(|e| *e)?))),
            None => Ok(None),
        }
    }
}

impl<T: Serialize> IntoResponse for Json<T> {
    fn into_response(self) -> Response {
        json_into_response(serde_json::to_vec(&self.0))
    }
}

/// Lean URL query extractor replacing `axum::extract::Query` (drops `serde_path_to_error` and `serde_urlencoded`).
#[derive(Debug, Clone, Copy, Default)]
pub struct Query<T>(pub T);

#[derive(Debug)]
struct QueryDeErr(String);
impl fmt::Display for QueryDeErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for QueryDeErr {}
impl serde::de::Error for QueryDeErr {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

struct QueryVal<'a>(&'a str);
impl<'de> serde::Deserializer<'de> for QueryVal<'de> {
    type Error = QueryDeErr;
    fn deserialize_any<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_str(self.0)
    }
    fn deserialize_bool<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            "true" => v.visit_bool(true),
            "false" => v.visit_bool(false),
            other => Err(QueryDeErr(format!("invalid bool `{other}`"))),
        }
    }
    fn deserialize_i64<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_i64(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u8<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u8(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u16<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u16(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u32<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u32(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u64<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u64(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_i32<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_i32(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_option<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_some(self)
    }
    fn deserialize_newtype_struct<V: serde::de::Visitor<'de>>(
        self,
        _: &'static str,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_newtype_struct(self)
    }
    fn deserialize_enum<V: serde::de::Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_enum(serde::de::value::StrDeserializer::new(self.0))
    }
    serde::forward_to_deserialize_any! {
        i8 i16 i128 u128 f32 f64 char str string bytes byte_buf unit unit_struct
        seq tuple tuple_struct map struct identifier ignored_any
    }
}

struct QueryMap<'a>(
    std::slice::Iter<'a, (std::borrow::Cow<'a, str>, std::borrow::Cow<'a, str>)>,
    Option<&'a str>,
);
impl<'de> serde::de::MapAccess<'de> for QueryMap<'de> {
    type Error = QueryDeErr;
    fn next_key_seed<K: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> std::result::Result<Option<K::Value>, Self::Error> {
        match self.0.next() {
            Some((k, v)) => {
                self.1 = Some(v.as_ref());
                seed.deserialize(serde::de::value::StrDeserializer::new(k.as_ref()))
                    .map(Some)
            }
            None => Ok(None),
        }
    }
    fn next_value_seed<V: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        let v = self.1.take().unwrap_or("");
        seed.deserialize(QueryVal(v))
    }
}

struct QueryDeserializer<'a>(&'a [(std::borrow::Cow<'a, str>, std::borrow::Cow<'a, str>)]);
impl<'de> serde::Deserializer<'de> for QueryDeserializer<'de> {
    type Error = QueryDeErr;
    fn deserialize_any<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_map(QueryMap(self.0.iter(), None))
    }
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes
        byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map
        struct enum identifier ignored_any
    }
}

#[inline(never)]
fn parse_query_pairs(parts: &Parts) -> Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> {
    form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes()).collect()
}

#[inline(never)]
fn query_decode_err(err: QueryDeErr) -> Response {
    ApiError(Error::bad(format!(
        "Failed to deserialize query string: {err}"
    )))
    .into_response()
}

impl<T, S> FromRequestParts<S> for Query<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        let pairs = parse_query_pairs(parts);
        T::deserialize(QueryDeserializer(&pairs))
            .map(Self)
            .map_err(query_decode_err)
    }
}
