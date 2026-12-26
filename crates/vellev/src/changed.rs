//! A changes request's body, read without holding it several times over
//! (DW-1052).
//!
//! It is checked as [`Strict`](crate::api::Strict) checks a body: read into a
//! tree, read from that as what it should be, written back and compared. Trees
//! and the writing back cost many times the body, so it is done for one change
//! at a time, the changes not yet looked at left as the bytes they were sent
//! in. What is refused, and in which words and order, is as it was for the
//! body read whole.
//!
//! A change's `properties` are kept just as they are sent, so nothing in them
//! can go unread: they are read once, apart from the rest of their change,
//! which is what is written back and compared. A body with a key `serde_json`
//! takes for its own is read whole, as before, from where that key is met: a
//! tree swaps such an object for what its string holds, which reading a change
//! at a time does not.

use std::collections::BTreeMap;
use std::fmt;

use axum::body::{Body, Bytes};
use axum::extract::rejection::JsonRejection;
use axum::extract::{FromRequest, Request};
use axum::Json;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use serde_json::{json, Value as Document};
use vellev_api::{Batch, Change};

use crate::api::{not_understood, path, strictly, Step};
use crate::metrics::{self, Stage};
use crate::problem::ApiError;
use crate::server::App;

/// The changes of a [`Batch`] that holds nothing the API does not understand.
pub struct Changed(pub Vec<Change>);

impl FromRequest<App> for Changed {
    type Rejection = ApiError;

    async fn from_request(request: Request, app: &App) -> Result<Self, ApiError> {
        let refused = |rejection| ApiError::unreadable(rejection, app.allowed().body_bytes);
        let (body, whole) = metrics::timed(Stage::Body, readable(request, app))
            .await
            .map_err(refused)?;
        if whole {
            let Json(sent) = Json::<Document>::from_bytes(&body).map_err(refused)?;
            drop(body);
            return strictly::<Batch>(&sent).map(|batch| Changed(batch.changes));
        }
        changes(&body).map(Changed)
    }
}

/// The key under which `serde_json` passes a value on as its raw text.
const RAW_VALUE: &str = "$serde_json::private::RawValue";

/// What [`Readable`] says on meeting such a key. A body whose own words put
/// this into a refusal is read whole too, and refused as it would be.
const READ_WHOLE: &str = "to be read whole, for a key of serde_json's own";

/// The body, refused as [`Json`] refuses one that is not JSON, and whether it
/// has a key [`RAW_VALUE`] and so is to be read whole. What is after such a
/// key is not looked at: a tree would have read what it holds first.
async fn readable(request: Request, app: &App) -> Result<(Bytes, bool), JsonRejection> {
    let (parts, body) = request.into_parts();
    // `Json` looks at the content type before it reads a byte: asked with
    // nothing to read, it says whether it would.
    let unread = Request::from_parts(parts.clone(), Body::empty());
    if let Err(refused @ JsonRejection::MissingJsonContentType(_)) =
        Json::<Readable>::from_request(unread, app).await
    {
        return Err(refused);
    }
    let body = Bytes::from_request(Request::from_parts(parts, body), app).await?;
    match Json::<Readable>::from_bytes(&body) {
        Ok(_) => Ok((body, false)),
        Err(refused) if refused.body_text().contains(READ_WHOLE) => Ok((body, true)),
        Err(refused) => Err(refused),
    }
}

/// Any JSON value, read and not kept. Unlike `serde`'s `IgnoredAny`, which skips over
/// what it is given, this has every number, string and level of nesting read
/// as they are when a value is built, and so is refused where one would be.
/// Stops, saying [`READ_WHOLE`], at a key that starts as [`RAW_VALUE`] does.
struct Readable;

impl<'de> Deserialize<'de> for Readable {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Readable)
    }
}

impl<'de> Visitor<'de> for Readable {
    type Value = Readable;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Readable, E> {
        Ok(Readable)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Readable, E> {
        Ok(Readable)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Readable, E> {
        Ok(Readable)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Readable, E> {
        Ok(Readable)
    }

    fn visit_str<E>(self, _: &str) -> Result<Readable, E> {
        Ok(Readable)
    }

    fn visit_unit<E>(self) -> Result<Readable, E> {
        Ok(Readable)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Readable, A::Error> {
        while items.next_element::<Readable>()?.is_some() {}
        Ok(Readable)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<Readable, A::Error> {
        // As a string, so that the path to what is refused names it.
        while let Some(key) = fields.next_key::<String>()? {
            if key.starts_with(RAW_VALUE) {
                return Err(serde::de::Error::custom(READ_WHOLE));
            }
            fields.next_value::<Readable>()?;
        }
        Ok(Readable)
    }
}

fn invalid(error: serde_json::Error) -> ApiError {
    ApiError::invalid(error.to_string())
}

/// What reading `sent` as a [`Batch`] says is wrong with it, `sent` being a
/// shape that is never one.
fn not_a_batch(sent: &Document) -> ApiError {
    match Batch::deserialize(sent) {
        Err(error) => invalid(error),
        Ok(_) => ApiError::invalid("not a batch of changes"),
    }
}

/// The changes of `body`, which [`readable`] has passed.
fn changes(body: &[u8]) -> Result<Vec<Change>, ApiError> {
    let root: &RawValue = serde_json::from_slice(body).map_err(invalid)?;
    match root.get().as_bytes().first() {
        Some(b'{') => {
            // Sorted and the last of a name kept, as a tree has them: the
            // order what is wrong is found in.
            let fields: BTreeMap<String, &RawValue> =
                serde_json::from_str(root.get()).map_err(invalid)?;
            let mut read = None;
            for (name, value) in &fields {
                if name != "changes" {
                    return Err(not_a_batch(&json!({ name: null })));
                }
                read = Some(listed(value)?);
            }
            match read {
                None => Err(not_a_batch(&json!({}))),
                Some((_, Some(unknown))) => {
                    Err(ApiError::invalid(format!("unknown field `{unknown}`")))
                }
                Some((changes, None)) => Ok(changes),
            }
        }
        // A batch sent as the list of its fields, which reading a tree as one
        // takes: nothing in it is then held against what was understood.
        Some(b'[') => {
            let fields: Vec<&RawValue> = serde_json::from_str(root.get()).map_err(invalid)?;
            if let [value] = fields[..] {
                return listed(value).map(|(changes, _)| changes);
            }
            // Not held beside the tree: it has a place for every element.
            drop(fields);
            let sent: Document = serde_json::from_str(root.get()).map_err(invalid)?;
            Err(not_a_batch(&sent))
        }
        _ => Err(not_a_batch(
            &serde_json::from_str(root.get()).map_err(invalid)?,
        )),
    }
}

/// The changes of the list `sent`, and the path to the first thing in them
/// that was not understood. A change that cannot be read is refused at once,
/// before any that only holds too much.
fn listed(sent: &RawValue) -> Result<(Vec<Change>, Option<String>), ApiError> {
    if !sent.get().starts_with('[') {
        let sent: Document = serde_json::from_str(sent.get()).map_err(invalid)?;
        let changes = Vec::<Change>::deserialize(&sent).map_err(invalid)?;
        return Ok((changes, None));
    }
    let sent: Vec<&RawValue> = serde_json::from_str(sent.get()).map_err(invalid)?;
    // Grown as they are read: a list of numbers, say, is refused at its first,
    // with no room made for the rest.
    let mut changes = Vec::new();
    let mut unknown = None;
    for (at, sent) in sent.into_iter().enumerate() {
        let (sent, properties) = apart(sent)?;
        let mut change = Change::deserialize(&sent).map_err(invalid)?;
        if unknown.is_none() {
            let understood = serde_json::to_value(&change).map_err(invalid)?;
            unknown = not_understood(&sent, &understood).map(|steps| {
                let mut from_the_top = vec![Step::Field("changes"), Step::Item(at)];
                from_the_top.extend(steps);
                path(&from_the_top)
            });
        }
        if let Some(properties) = properties {
            put_back(&mut change, properties)?;
        }
        changes.push(change);
    }
    Ok((changes, unknown))
}

/// The change `sent` as a tree with its `properties`, if they are an object,
/// left empty in it, and those properties' own bytes. An object reads as
/// properties whatever it holds, so leaving it out changes no refusal.
fn apart(sent: &RawValue) -> Result<(Document, Option<&RawValue>), ApiError> {
    if !sent.get().starts_with('{') {
        return Ok((serde_json::from_str(sent.get()).map_err(invalid)?, None));
    }
    // The last of a name kept, as a tree has it.
    let fields: BTreeMap<String, &RawValue> = serde_json::from_str(sent.get()).map_err(invalid)?;
    let mut tree = serde_json::Map::new();
    let mut properties = None;
    for (name, value) in fields {
        let value = if name == "properties" && value.get().starts_with('{') {
            properties = Some(value);
            json!({})
        } else {
            serde_json::from_str(value.get()).map_err(invalid)?
        };
        tree.insert(name, value);
    }
    Ok((Document::Object(tree), properties))
}

/// Give `change` the properties [`apart`] left out of it.
fn put_back(change: &mut Change, sent: &RawValue) -> Result<(), ApiError> {
    // A change of any other kind was refused for having them.
    if let Change::Upsert { properties, .. }
    | Change::Insert { properties, .. }
    | Change::Patch { properties, .. } = change
    {
        *properties = serde_json::from_str(sent.get()).map_err(invalid)?;
    }
    Ok(())
}
