//! The API's routes: what each takes, does and answers.

use std::time::Duration;

use axum::extract::{FromRequest, FromRequestParts, Path, Query, State as Shared};
use axum::http::request::Parts;
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value as Document;
use vellev_api::{
    After, Backup, BackupRequest, BackupState, BackupStatus, Backups, Batch, Bounded, Change,
    Changes, Code, Collections, Consistency, Content, Counted, Counting,
    Described as CollectionDescribed, Elsewhere, Failure, Found, Hybrid, IssuedKey, Keyword,
    Limits, Missing, Nearest, ObjectQuery, Objects, OnlyIf, Outcome, Page, RestorePoint,
    RestorePoints, RestoreTo, RestoreWindow, Restored, Results, Shipped, ShippingRestarted, Stored,
    TenantKey, TenantKeys, TenantPage, Tenants, VectorFormat, Weighted, WithoutOpening, Written,
    AFTER, CONSISTENCY, REQUEST,
};
use vellev_core::{
    Collection, CollectionName, Object, ObjectId, Property, RequestId, TenantId, Version,
};
use vellev_node::{Freshness, QueryEmbedding, Reader, ShippedPoint};
use vellev_storage::coordinator::{Incarnation, LogPosition, Point, MAX_RESTORE_WINDOW};
use vellev_storage::{off_the_runtime, Batch as Writes, Hybrid as HybridQuery, Keywords, Work};
use vellev_storage::{
    Condition, Fused, Hit, Mutation, Query as VectorQuery, Receipt, Scored, State, DEFAULT_ALPHA,
};

use crate::changed::Changed;
use crate::identity::Viewer;
use crate::metrics::{self, Stage};
use crate::problem::ApiError;
use crate::sampler::Drawn;
use crate::server::{App, WordsAlone};

type Answer<T> = Result<Json<T>, ApiError>;

/// A JSON body, refused in the API's own words when it does not fit.
pub struct Body<T>(T);

impl<T: DeserializeOwned> FromRequest<App> for Body<T> {
    type Rejection = ApiError;

    async fn from_request(request: axum::extract::Request, app: &App) -> Result<Self, ApiError> {
        let Json(read) = json(request, app).await?;
        Ok(Body(read))
    }
}

/// A JSON body, refused as too large past the most the node takes.
async fn json<T: DeserializeOwned>(
    request: axum::extract::Request,
    app: &App,
) -> Result<Json<T>, ApiError> {
    metrics::timed(Stage::Body, Json::<T>::from_request(request, app))
        .await
        .map_err(|rejection| ApiError::unreadable(rejection, app.allowed().body_bytes))
}

/// A JSON body that must hold nothing the API does not understand, at any
/// depth. Schemas tolerate fields they do not know, so that what a newer
/// release stores or answers still reads; a caller's misspelt field is
/// refused here instead. What is understood is what reading the body and
/// writing it back keeps, so a type read here may skip writing a field
/// only when it is `None`, or a field sent with its default would be
/// taken for one not understood.
pub struct Strict<T>(T);

impl<T: DeserializeOwned + Serialize> FromRequest<App> for Strict<T> {
    type Rejection = ApiError;

    async fn from_request(request: axum::extract::Request, app: &App) -> Result<Self, ApiError> {
        let Json(sent) = json::<Document>(request, app).await?;
        strictly(&sent).map(Strict)
    }
}

/// `sent` read as a `T`, refused if that drops anything of it.
pub(crate) fn strictly<T: DeserializeOwned + Serialize>(sent: &Document) -> Result<T, ApiError> {
    let read = T::deserialize(sent).map_err(|error| ApiError::invalid(error.to_string()))?;
    let understood =
        serde_json::to_value(&read).map_err(|error| ApiError::invalid(error.to_string()))?;
    match not_understood(sent, &understood) {
        Some(steps) => Err(ApiError::invalid(format!(
            "unknown field `{}`",
            path(&steps)
        ))),
        None => Ok(read),
    }
}

/// A [`Strict`] body that may be left out altogether.
pub struct IfSent<T>(T);

impl<T: DeserializeOwned + Serialize + Default> FromRequest<App> for IfSent<T> {
    type Rejection = ApiError;

    async fn from_request(request: axum::extract::Request, app: &App) -> Result<Self, ApiError> {
        // Read whole: a chunked body says nothing of its length, and may be
        // empty. The route took any body before it took one of these.
        let (parts, body) = request.into_parts();
        let read = axum::extract::Request::from_parts(parts.clone(), body);
        let bytes = axum::body::Bytes::from_request(read, app)
            .await
            .map_err(|rejection| match rejection.status() {
                StatusCode::PAYLOAD_TOO_LARGE => {
                    ApiError::too_large(app.allowed().body_bytes, rejection.body_text())
                }
                _ => ApiError::invalid(rejection.body_text()),
            })?;
        if bytes.is_empty() {
            return Ok(IfSent(T::default()));
        }
        // `null` is nothing sent too.
        let sent = axum::extract::Request::from_parts(parts, bytes.into());
        let Strict(read) = Strict::<Option<T>>::from_request(sent, app).await?;
        Ok(IfSent(read.unwrap_or_default()))
    }
}

/// The first field of `sent` that reading it into `understood` dropped,
/// as the steps to it from the outside in. A null is as good as absent.
pub(crate) fn not_understood<'a>(
    sent: &'a Document,
    understood: &Document,
) -> Option<Vec<Step<'a>>> {
    let deeper = |step: Step<'a>, mut rest: Vec<Step<'a>>| {
        rest.insert(0, step);
        rest
    };
    match (sent, understood) {
        (Document::Object(sent), Document::Object(understood)) => {
            sent.iter()
                .find_map(|(name, value)| match understood.get(name) {
                    Some(kept) => {
                        not_understood(value, kept).map(|rest| deeper(Step::Field(name), rest))
                    }
                    None if value.is_null() => None,
                    // Sent as its default, which is not written back.
                    None if *value == Document::Bool(true) && left_out(name, understood) => None,
                    None => Some(vec![Step::Field(name)]),
                })
        }
        (Document::Array(sent), Document::Array(understood)) => sent
            .iter()
            .zip(understood)
            .enumerate()
            .find_map(|(at, (value, kept))| {
                not_understood(value, kept).map(|rest| deeper(Step::Item(at), rest))
            }),
        _ => None,
    }
}

/// Whether `name` is a field of `understood` that is not written back when
/// true, its default: a collection's `backup`, or a property's `stored`.
fn left_out(name: &str, understood: &serde_json::Map<String, Document>) -> bool {
    match name {
        "backup" => understood.contains_key("embedding"),
        "stored" => understood.contains_key("data_type"),
        _ => false,
    }
}

/// One step into a JSON document.
pub(crate) enum Step<'a> {
    Field(&'a str),
    Item(usize),
}

/// Steps written as a path, `properties[0].searchable`.
pub(crate) fn path(steps: &[Step<'_>]) -> String {
    steps
        .iter()
        .enumerate()
        .fold(String::new(), |path, (at, step)| match step {
            Step::Field(name) if at == 0 => format!("{path}{name}"),
            Step::Field(name) => format!("{path}.{name}"),
            Step::Item(index) => format!("{path}[{index}]"),
        })
}

/// What a route's path names, refused likewise.
#[derive(FromRequestParts)]
#[from_request(via(Path), rejection(ApiError))]
pub struct Named<T>(T);

#[derive(FromRequestParts)]
#[from_request(via(Query), rejection(ApiError))]
pub struct Asked<T>(T);

/// The headers that say how fresh a read must be.
#[derive(utoipa::IntoParams)]
#[into_params(parameter_in = Header)]
pub struct ReadHeaders {
    /// `incarnation.position`, as a write of the caller's answered: the
    /// read is answered at or past it, or refused.
    #[param(rename = "x-vellev-after")]
    after: Option<String>,
    /// `session` (the default), `strong` or `eventual`.
    #[param(rename = "x-vellev-consistency", value_type = Option<Consistency>)]
    consistency: Option<String>,
}

/// The header that names a write, so that a try of it again is answered
/// as the first was rather than made twice.
#[derive(utoipa::IntoParams)]
#[into_params(parameter_in = Header)]
pub struct WriteHeaders {
    /// A UUID naming the write, the same on every try of it. A write
    /// naming one answered in the last fifteen minutes is answered as it
    /// was then, and nothing of it is made again.
    #[param(rename = "x-vellev-request", value_type = Option<String>, format = Uuid)]
    request: Option<String>,
}

/// The request a write names in its [`WriteHeaders`], if any.
pub struct Requested(Option<RequestId>);

impl<S: Send + Sync> FromRequestParts<S> for Requested {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, ApiError> {
        let invalid = || ApiError::invalid(format!("{REQUEST} is not a UUID"));
        let request = parts
            .headers
            .get(REQUEST)
            .map(|value| value.to_str().map(str::to_string).map_err(|_| invalid()))
            .transpose()?;
        let asked = WriteHeaders { request };
        asked
            .request
            .map(|text| text.parse().map_err(|_| invalid()))
            .transpose()
            .map(Requested)
    }
}

/// How fresh a read must be, from its [`ReadHeaders`]. A session read
/// without a point to reach is answered with what the node has.
pub struct Fresh(Freshness);

impl<S: Send + Sync> FromRequestParts<S> for Fresh {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, ApiError> {
        let header = |name: &str| -> Result<Option<String>, ApiError> {
            parts
                .headers
                .get(name)
                .map(|value| {
                    value
                        .to_str()
                        .map(str::to_string)
                        .map_err(|_| ApiError::invalid(format!("{name} is not text")))
                })
                .transpose()
        };
        let asked = ReadHeaders {
            after: header(AFTER)?,
            consistency: header(CONSISTENCY)?,
        };
        let consistency = match asked.consistency {
            Some(text) => text.parse().map_err(ApiError::invalid)?,
            None => Consistency::default(),
        };
        let after = asked
            .after
            .map(|text| text.parse::<After>().map_err(ApiError::invalid))
            .transpose()?;
        Ok(Fresh(match (consistency, after) {
            (Consistency::Strong, _) => Freshness::Strong,
            (Consistency::Session, Some(after)) => {
                Freshness::After(Incarnation(after.incarnation), LogPosition(after.position))
            }
            (Consistency::Session, None) | (Consistency::Eventual, _) => Freshness::Eventual,
        }))
    }
}

/// `object` as it is answered, with its vector if `vectors` and its
/// `version` either way: what found the object says it is, of the vector
/// stored, which a row in a segment keeps apart from the object.
fn stored(object: &Object, vector: Option<&[f32]>, carry: Carry, version: Version) -> Stored {
    let (id, properties) = (object.id, object.properties_json());
    match (carry, vector) {
        (Carry::Json, Some(vector)) => Stored::new(id, properties, Some(vector.to_vec()), version),
        (Carry::Base64, Some(vector)) => Stored::new(id, properties, None, version)
            .with_vector_base64(vellev_api::wire::encode(vector)),
        _ => Stored::new(id, properties, None, version),
    }
}

/// How an answer carries the vector of each object it holds, if it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Carry {
    No,
    Json,
    Base64,
}

impl Carry {
    /// What a request asks: no vector unless `vectors`, then the array
    /// unless it asks for base64.
    fn asked(vectors: bool, format: Option<VectorFormat>) -> Self {
        match (vectors, format.unwrap_or_default()) {
            (false, _) => Carry::No,
            (true, VectorFormat::Json) => Carry::Json,
            (true, VectorFormat::Base64) => Carry::Base64,
            // A format a later release adds: this one answers as it always did.
            (true, _) => Carry::Json,
        }
    }
}

fn written(receipt: Receipt) -> Written {
    use vellev_storage::Outcome as Did;
    let outcomes = receipt
        .outcomes
        .into_iter()
        .map(|outcome| match outcome {
            Did::Applied => Outcome::Applied,
            Did::Unchanged => Outcome::Unchanged,
            Did::Value(value) => Outcome::Value {
                value: value.to_json(),
            },
            Did::Deleted(count) => Outcome::Deleted { count },
        })
        .collect();
    Written::new(receipt.incarnation.0, receipt.position.0, outcomes)
}

fn condition(only_if: Option<OnlyIf>) -> Option<Condition> {
    only_if.map(|OnlyIf { property, equals }| Condition { property, equals })
}

fn mutation(change: Change) -> Mutation {
    match change {
        Change::CreateCollection { schema } => Mutation::CreateCollection(schema),
        Change::AddProperty {
            collection,
            property,
        } => Mutation::AddProperty {
            collection,
            property,
        },
        Change::DropCollection { collection } => Mutation::DropCollection(collection),
        Change::Upsert {
            collection,
            id,
            properties,
            vector,
            only_if_version,
        } => Mutation::Upsert {
            collection,
            id,
            properties,
            vector,
            only_if_version,
        },
        Change::Insert {
            collection,
            id,
            properties,
            vector,
        } => Mutation::Insert {
            collection,
            id,
            properties,
            vector,
        },
        Change::Patch {
            collection,
            id,
            properties,
            vector,
            only_if,
            only_if_version,
        } => Mutation::Patch {
            collection,
            id,
            properties,
            vector,
            only_if: condition(only_if),
            only_if_version,
        },
        Change::Increment {
            collection,
            id,
            property,
            by,
        } => Mutation::Increment {
            collection,
            id,
            property,
            by,
        },
        Change::Append {
            collection,
            id,
            property,
            values,
            unique,
        } => Mutation::Append {
            collection,
            id,
            property,
            values,
            unique,
        },
        Change::Delete {
            collection,
            id,
            only_if_version,
        } => Mutation::Delete {
            collection,
            id,
            only_if_version,
        },
        Change::DeleteWhere {
            collection,
            filter,
            limit,
        } => Mutation::DeleteWhere {
            collection,
            filter,
            limit: limit.map(|limit| limit as usize),
        },
    }
}

async fn write(
    app: &App,
    tenant: &TenantId,
    request: Option<RequestId>,
    mutations: Vec<Mutation>,
) -> Answer<Written> {
    mutations.iter().try_for_each(|mutation| match mutation {
        Mutation::CreateCollection(schema) => app.embeds_through(schema),
        _ => Ok(()),
    })?;
    let node = app.node()?;
    let batch = Writes { request, mutations };
    // What the body came to once parsed, before anything waits.
    let mut permit = crate::weighed::taken();
    if let Some(permit) = permit.as_mut() {
        permit
            .parsed(&batch)
            .map_err(|refused| refused.error(tenant))?;
    }
    node.refuse_unembeddable(tenant, &batch).await?;
    let held = node.tenant(tenant).await?;
    match held.write_holding(batch, permit).await {
        Ok(receipt) => Ok(Json(written(receipt))),
        Err(error) => {
            node.give_up_if_unable(&held, &error).await;
            Err(error.into())
        }
    }
}

/// Read `tenant` through `reader` in a turn of the node's, off the async
/// runtime's threads: a search can take long enough to hold up other
/// requests.
///
/// The turn is taken here, with nothing left to wait for but a thread,
/// so that it is kept for the reading alone. A read turned away for want
/// of one was let through by its tenant's rate before, and the node is
/// told, which gives that back unless something costly was done for the
/// read on the way here. A read that had its turn is a query, however it
/// then ends.
async fn read<T: Send + 'static>(
    app: &App,
    tenant: &TenantId,
    reader: Reader,
    f: impl FnOnce(&State, &mut Work, usize) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    read_sighted(app, tenant, reader, move |state, work, split, _| {
        f(state, work, split)
    })
    .await
}

/// As [`read`], the closure also given a sighting of the partition read,
/// taken in the same look at the state: for a search that may be sampled
/// for its recall.
async fn read_sighted<T: Send + 'static>(
    app: &App,
    tenant: &TenantId,
    reader: Reader,
    f: impl FnOnce(&State, &mut Work, usize, vellev_node::Sighting<'_>) -> Result<T, ApiError>
        + Send
        + 'static,
) -> Result<T, ApiError> {
    let turn = match app.reading(tenant).await {
        Ok(turn) => turn,
        Err(turned_away) => {
            app.node()?.unread(tenant, &reader);
            return Err(turned_away);
        }
    };
    // How many parts the search may be split into, by how busy the node
    // is as the read begins.
    let split = turn.split();
    let (read, work) = turn
        .run(move || {
            let mut work = Work::default();
            let read = reader.read_sighted(|state, sighting| f(state, &mut work, split, sighting));
            (read, work)
        })
        .await?;
    metrics::read_ended(&work);
    read
}

fn weights(properties: &[Weighted]) -> Vec<(&str, f32)> {
    properties
        .iter()
        .map(|weighted| (weighted.property.as_str(), weighted.weight))
        .collect()
}

/// The most a caller may ask of the node: the same for every caller, and
/// reached by every key.
#[utoipa::path(
    get,
    path = "/v1/limits",
    responses((status = OK, body = Limits), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn limits(Shared(app): Shared<App>) -> Json<Limits> {
    Json(app.allowed())
}

#[utoipa::path(
    get,
    path = "/v1/tenants",
    params(TenantPage),
    responses((status = OK, body = Tenants), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn tenants(Shared(app): Shared<App>, Asked(page): Asked<TenantPage>) -> Answer<Tenants> {
    let limit = app.limit(page.limit)?;
    let tenants = app.node()?.tenants(page.after.as_ref(), limit).await?;
    let next = tenants.last().filter(|_| tenants.len() == limit).cloned();
    Ok(Json(Tenants::new(tenants, next)))
}

/// Creating a tenant that exists changes nothing.
#[utoipa::path(
    put,
    path = "/v1/tenants/{tenant}",
    params(("tenant" = TenantId, Path,)),
    responses((status = NO_CONTENT), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn create_tenant(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
) -> Result<StatusCode, ApiError> {
    app.node()?.create_tenant(&tenant).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// How far back the tenant may be restored, and the earliest and latest
/// states it may be put back to.
#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant}/restore-points",
    params(("tenant" = TenantId, Path,)),
    responses((status = OK, body = RestorePoints), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn restore_points(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
) -> Answer<RestorePoints> {
    let (window, points) = app.node()?.restore_points(&tenant).await?.ok_or_else(|| {
        ApiError::not_found(Missing::Tenant, format!("tenant {tenant} does not exist"))
    })?;
    let (earliest, latest) = points.unzip();
    Ok(Json(RestorePoints::new(
        window.as_secs(),
        earliest.map(described),
        latest.map(described),
    )))
}

/// Put the tenant back as it stood at a moment or a commit within its
/// restore window, or as one of its own backups took it; a point out of
/// reach, a moment to come, or a backup that is not its own is not found.
/// A restore from the backup store may be asked for without opening the
/// tenant, for one whose log cannot be replayed: everything committed after
/// what is restored is set aside, and it is refused as a conflict, naming
/// those positions, until the request accepts them.
/// To adopt a backup instead takes up again a tenant this cluster has
/// lost, from any backup kept under its name, and with the keys the backup
/// kept only if asked: as any restore, only an admin key may ask for it.
/// Nothing is lost: the restore is a commit of its own, and the states
/// before it can be gone back to as before. Writes are refused as
/// unavailable while it runs, and requests answered before it stay
/// answered. A restore goes on even if the caller stops waiting, until it
/// ends or the node lets the tenant go. One that fails or is stopped once
/// its commit was begun is looked for: it is answered as made if it was,
/// and otherwise as of unknown outcome, to be asked for again by its name.
/// One named by `x-vellev-request` is made once: asked for again, it is
/// answered as it was, waiting for it if it still runs. Another restore of
/// the tenant is refused as a conflict while one runs.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/restore",
    params(WriteHeaders, ("tenant" = TenantId, Path,)),
    request_body = RestoreTo,
    responses((status = OK, body = Restored), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn restore(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
    Requested(request): Requested,
    Body(to): Body<RestoreTo>,
) -> Answer<Restored> {
    let node = app.node()?;
    let request = request.unwrap_or_else(RequestId::generate);
    let mut newest_shipped = None;
    let mut lost = None;
    let mut without = None;
    // Looked up first: once adopted, or pruned, it may not be found again.
    let left_out = match &to {
        RestoreTo::Backup(id)
        | RestoreTo::WithoutOpening(WithoutOpening {
            from: Elsewhere::Backup(id),
            ..
        }) => node.left_out_of(&tenant, *id).await?,
        RestoreTo::Adopt(adopt) => node.left_out_of(&tenant, adopt.backup).await?,
        RestoreTo::At(_)
        | RestoreTo::Position(_)
        | RestoreTo::Shipped(_)
        | RestoreTo::WithoutOpening(WithoutOpening {
            from: Elsewhere::Shipped(_),
            ..
        }) => Vec::new(),
    };
    let restored = match to {
        RestoreTo::At(at) => node.restore(&tenant, Point::At(at), request).await?,
        RestoreTo::Position(position) => {
            let point = Point::Position(LogPosition(position));
            node.restore(&tenant, point, request).await?
        }
        RestoreTo::Adopt(adopt) => {
            let (backup, with_keys) = (adopt.backup, adopt.with_keys);
            node.adopt_backup(&tenant, backup, with_keys, request)
                .await?
        }
        RestoreTo::Backup(id) => node.restore_backup(&tenant, id, request).await?,
        RestoreTo::Shipped(shipped) => {
            let made = node
                .restore_shipped(&tenant, shipped_point(shipped), request)
                .await?;
            newest_shipped = made.newest_shipped.map(|position| position.0);
            lost = made.lost.map(|(first, last)| (first.0, last.0));
            made.restored
        }
        RestoreTo::WithoutOpening(WithoutOpening { from, accepting }) => {
            let accepting =
                accepting.map(|named| (LogPosition(named.first), LogPosition(named.last)));
            match from {
                Elsewhere::Backup(id) => {
                    let (restored, told) = node
                        .restore_backup_without_opening(&tenant, id, request, accepting)
                        .await?;
                    without = told;
                    restored
                }
                Elsewhere::Shipped(shipped) => {
                    let point = shipped_point(shipped);
                    let made = node
                        .restore_shipped_without_opening(&tenant, point, request, accepting)
                        .await?;
                    newest_shipped = made.newest_shipped.map(|position| position.0);
                    without = made.without_opening;
                    made.restored
                }
            }
        }
    };
    let vellev_storage::coordinator::Restored {
        restore,
        incarnation,
        position,
    } = restored;
    let from = RestorePoint::new(restore.from.0, restore.from_at);
    let mut answer = Restored::new(from, incarnation.0, position.0)
        .shipped_through(newest_shipped)
        .lost_positions(lost);
    if let Some(told) = without {
        let set_aside = told.set_aside.map(|(first, last)| (first.0, last.0));
        answer = answer.without_opening(set_aside, told.unread, told.checkpoint_unreached);
    }
    answer.left_out = left_out.iter().map(ToString::to_string).collect();
    Ok(Json(answer))
}

/// The point of the shipped history `shipped` names.
fn shipped_point(shipped: Shipped) -> ShippedPoint {
    match shipped {
        Shipped::At(at) => ShippedPoint::At(at),
        Shipped::Position(position) => ShippedPoint::Position(LogPosition(position)),
        Shipped::Latest => ShippedPoint::Latest,
    }
}

/// Back the tenant up now, whenever it was last backed up. A body may say,
/// for this backup alone, which collections it holds or leaves out.
///
/// With a request name (`x-vellev-request`, a UUID), a backup asked for
/// again under it is answered with the backup it made, for a day after it
/// was taken, and is not made twice. Asked for while the first is made, it
/// is refused as unavailable, with a wait, to be asked for again under the
/// name. The same name with other settings is refused as unprocessable.
/// With no name a backup is made each time.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/backups",
    params(WriteHeaders, ("tenant" = TenantId, Path,)),
    request_body = Option<BackupRequest>,
    responses((status = CREATED, body = Backup), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn back_up(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
    Requested(request): Requested,
    IfSent(asked): IfSent<BackupRequest>,
) -> Result<(StatusCode, Json<Backup>), ApiError> {
    let mut choices = std::collections::BTreeMap::new();
    for (name, held) in asked.collections {
        let name = CollectionName::new(&name).map_err(|e| ApiError::invalid(e.to_string()))?;
        choices.insert(name, held);
    }
    let node = app.node()?;
    let backup = match request {
        Some(request) => node.back_up_as(&tenant, choices, request).await?,
        None => node.back_up_choosing(&tenant, choices).await?,
    };
    Ok((StatusCode::CREATED, Json(kept(backup))))
}

/// The tenant's backups, oldest first.
#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant}/backups",
    params(("tenant" = TenantId, Path,)),
    responses((status = OK, body = Backups), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn backups(Shared(app): Shared<App>, Named(tenant): Named<TenantId>) -> Answer<Backups> {
    let backups = app.node()?.backups(&tenant).await?;
    Ok(Json(Backups::new(backups.into_iter().map(kept).collect())))
}

/// What shipping the tenant's history to the backup store is doing: its
/// state, how far it has shipped, how long what waits has waited, and why
/// it stopped if it has. Told by the coordinator, so the same from any node.
/// Asking changes nothing: nothing is deleted or begun, and shipping is
/// not turned on or off.
#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant}/backups/status",
    params(("tenant" = TenantId, Path,)),
    responses((status = OK, body = BackupStatus), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn backup_status(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
) -> Answer<BackupStatus> {
    use vellev_node::ShippingState;
    let made = app.node()?.shipping_status(&tenant).await?;
    let mut status = BackupStatus::new(match made.state {
        ShippingState::Off => BackupState::Off,
        ShippingState::Paused => BackupState::Paused,
        ShippingState::Bootstrapping => BackupState::Bootstrapping,
        ShippingState::Ok => BackupState::Ok,
        ShippingState::Behind => BackupState::Behind,
        ShippingState::Stalled => BackupState::Stalled,
    });
    status.committed = made.committed.map(|position| position.0);
    status.shipped = made.shipped.map(|position| position.0);
    status.shipped_at = made.shipped_at;
    status.lag_seconds = made.lag.map(|lag| lag.as_secs_f64());
    status.stalled = made.stalled;
    status.begins = made.begins.map(|position| position.0);
    Ok(Json(status))
}

/// Start the tenant's shipping again after the coordinator's database was
/// restored to an earlier time and left it stalled. Nothing shipped is
/// deleted or changed. The tenant is given a checkpoint past what was
/// shipped, counted as a restore, so its collections' identities change and
/// clients fetch them again; no restore is answered from what was shipped
/// for the positions between the two histories. Refused as a conflict unless
/// the run is stalled for a database restored. Made by the node that writes
/// the tenant; a request named by `x-vellev-request` that failed part way is
/// finished by asking again.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/backups/shipping-restart",
    params(WriteHeaders, ("tenant" = TenantId, Path,)),
    responses((status = OK, body = ShippingRestarted), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn restart_shipping(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
    Requested(request): Requested,
) -> Answer<ShippingRestarted> {
    let request = request.unwrap_or_else(RequestId::generate);
    let made = app.node()?.restart_shipping(&tenant, request).await?;
    Ok(Json(ShippingRestarted::new(made.shared.0, made.base.0)))
}

/// A backup as the API describes it.
fn kept(backup: vellev_storage::backups::Backup) -> Backup {
    let mut kept = Backup::new(
        backup.id,
        backup.taken_at,
        backup.position().0,
        backup.files().count(),
    );
    kept.lineage = Some(backup.lineage.0);
    kept.cluster = Some(backup.cluster.0);
    kept.left_out = backup.left_out.iter().map(ToString::to_string).collect();
    kept
}

/// Set how far back the tenant may be restored, or with none go back to
/// the default.
#[utoipa::path(
    put,
    path = "/v1/tenants/{tenant}/restore-window",
    params(("tenant" = TenantId, Path,)),
    request_body = RestoreWindow,
    responses((status = NO_CONTENT), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn set_restore_window(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
    Body(window): Body<RestoreWindow>,
) -> Result<StatusCode, ApiError> {
    let most = MAX_RESTORE_WINDOW.as_secs();
    let message = || format!("a restore window is from 1 to {most} seconds");
    match window.secs {
        Some(0) => return Err(ApiError::invalid(message())),
        Some(secs) if secs > most => {
            return Err(ApiError::beyond(
                Bounded::RestoreWindowSecs,
                most,
                message(),
            ))
        }
        _ => {}
    }
    let set = app
        .node()?
        .set_restore_window(&tenant, window.secs.map(Duration::from_secs))
        .await?;
    match set {
        true => Ok(StatusCode::NO_CONTENT),
        false => Err(ApiError::not_found(
            Missing::Tenant,
            format!("tenant {tenant} does not exist"),
        )),
    }
}

/// A restore point as the API describes it.
fn described(point: vellev_storage::coordinator::RestorePoint) -> RestorePoint {
    RestorePoint::new(point.position.0, point.at)
}

/// Issue a key that reaches this tenant alone. Only an admin key may.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/keys",
    params(("tenant" = TenantId, Path,)),
    responses((status = CREATED, body = IssuedKey), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn issue_key(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
) -> Result<(StatusCode, Json<IssuedKey>), ApiError> {
    let issued = app.node()?.issue_key(&tenant).await?.ok_or_else(|| {
        ApiError::not_found(Missing::Tenant, format!("tenant {tenant} does not exist"))
    })?;
    let issued = IssuedKey::new(issued.key.id, issued.secret, issued.key.created);
    Ok((StatusCode::CREATED, Json(issued)))
}

/// The keys that reach this tenant, without their secrets. Only an admin
/// key may list them.
#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant}/keys",
    params(("tenant" = TenantId, Path,)),
    responses((status = OK, body = TenantKeys), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn tenant_keys(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
) -> Answer<TenantKeys> {
    let keys = app.node()?.keys(&tenant).await?;
    let keys = keys
        .into_iter()
        .map(|key| TenantKey::new(key.id, key.created))
        .collect();
    Ok(Json(TenantKeys::new(keys)))
}

/// Revoke one of this tenant's keys. Only an admin key may.
#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant}/keys/{id}",
    params(("tenant" = TenantId, Path,), ("id" = uuid::Uuid, Path,)),
    responses((status = NO_CONTENT), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn revoke_key(
    Shared(app): Shared<App>,
    Named((tenant, id)): Named<(TenantId, uuid::Uuid)>,
) -> Result<StatusCode, ApiError> {
    match app.node()?.revoke_key(&tenant, id).await? {
        true => Ok(StatusCode::NO_CONTENT),
        false => Err(ApiError::not_found(
            Missing::Key,
            format!("tenant {tenant} has no key {id}"),
        )),
    }
}

/// Forget the tenant and everything in it.
#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant}",
    params(("tenant" = TenantId, Path,)),
    responses((status = NO_CONTENT), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn drop_tenant(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
) -> Result<StatusCode, ApiError> {
    match app.node()?.drop_tenant(&tenant).await? {
        true => Ok(StatusCode::NO_CONTENT),
        false => Err(ApiError::not_found(
            Missing::Tenant,
            format!("tenant {tenant} does not exist"),
        )),
    }
}

/// Apply several changes as one atomic step, each seeing those before it.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/changes",
    params(WriteHeaders, ("tenant" = TenantId, Path,)),
    request_body = Batch,
    responses((status = OK, body = Written), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn changes(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
    Requested(request): Requested,
    Changed(changes): Changed,
) -> Answer<Written> {
    write(
        &app,
        &tenant,
        request,
        changes.into_iter().map(mutation).collect(),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant}/collections",
    params(ReadHeaders, ("tenant" = TenantId, Path,)),
    responses((status = OK, body = Collections), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn collections(
    Shared(app): Shared<App>,
    Named(tenant): Named<TenantId>,
    Fresh(fresh): Fresh,
) -> Answer<Collections> {
    let tenant = metrics::timed(Stage::Reader, app.node()?.reader(&tenant, fresh)).await?;
    let collections = tenant.read(|state| {
        let with = |schema: &Collection| with_identity(state, schema.clone());
        state.collections().map(with).collect()
    });
    Ok(Json(Collections::new(collections)))
}

/// `schema` as `state` holds it, with its identity.
fn with_identity(state: &State, schema: Collection) -> CollectionDescribed {
    let identity = state.identity(&schema.name);
    CollectionDescribed::new(schema, identity)
}

fn schema(state: &State, collection: &CollectionName) -> Result<Collection, ApiError> {
    state.collection(collection).cloned().ok_or_else(|| {
        ApiError::not_found(
            Missing::Collection,
            format!("collection {collection} does not exist"),
        )
    })
}

#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant}/collections/{collection}",
    params(ReadHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    responses((status = OK, body = CollectionDescribed), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn collection(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Fresh(fresh): Fresh,
) -> Answer<CollectionDescribed> {
    let tenant = metrics::timed(Stage::Reader, app.node()?.reader(&tenant, fresh)).await?;
    let found =
        tenant.read(|state| schema(state, &collection).map(|schema| with_identity(state, schema)));
    Ok(Json(found?))
}

#[utoipa::path(
    put,
    path = "/v1/tenants/{tenant}/collections/{collection}",
    params(WriteHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    request_body = Collection,
    responses((status = OK, body = Written), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn create_collection(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Requested(request): Requested,
    Strict(sent): Strict<CollectionDescribed>,
) -> Answer<Written> {
    // The identity a collection was read with is no part of what makes one.
    let schema = sent.collection;
    if schema.name != collection {
        return Err(ApiError::invalid(format!(
            "the schema is named {}, and the path {collection}",
            schema.name
        )));
    }
    write(
        &app,
        &tenant,
        request,
        vec![Mutation::CreateCollection(Box::new(schema))],
    )
    .await
}

#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant}/collections/{collection}",
    params(WriteHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    responses((status = OK, body = Written), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn drop_collection(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Requested(request): Requested,
) -> Answer<Written> {
    write(
        &app,
        &tenant,
        request,
        vec![Mutation::DropCollection(collection)],
    )
    .await
}

/// Adding a property that exists unchanged changes nothing.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/collections/{collection}/properties",
    params(WriteHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    request_body = Property,
    responses((status = OK, body = Written), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn add_property(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Requested(request): Requested,
    Strict(property): Strict<Property>,
) -> Answer<Written> {
    let added = Mutation::AddProperty {
        collection,
        property,
    };
    write(&app, &tenant, request, vec![added]).await
}

#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant}/collections/{collection}/objects/{id}",
    params(ReadHeaders, ObjectQuery, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,), ("id" = ObjectId, Path,)),
    responses((status = OK, body = Stored), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn object(
    Shared(app): Shared<App>,
    Named((tenant, collection, id)): Named<(TenantId, CollectionName, ObjectId)>,
    Fresh(fresh): Fresh,
    viewer: Viewer,
    Asked(query): Asked<ObjectQuery>,
) -> Answer<Stored> {
    let carry = Carry::asked(true, query.vector_format);
    let tenant = metrics::timed(Stage::Reader, app.node()?.reader(&tenant, fresh)).await?;
    tenant
        .read(|state| {
            let schema = schema(state, &collection)?;
            // A vector in a mapped file is read in from the disk as it is
            // copied, which this thread's other work does not wait for.
            let from_disk = state.vector_may_read_disk(&collection, id);
            let found = state
                .get(&collection, id)
                .filter(|found| viewer.sees(&schema, found.object))
                .map(|found| {
                    let copied = || stored(found.object, found.vector, carry, found.version());
                    match from_disk {
                        true => off_the_runtime(copied),
                        false => copied(),
                    }
                });
            found.ok_or_else(|| {
                ApiError::not_found(
                    Missing::Object,
                    format!("object {id} does not exist in {collection}"),
                )
            })
        })
        .map(Json)
}

/// Store the object whole, replacing any stored under its id.
#[utoipa::path(
    put,
    path = "/v1/tenants/{tenant}/collections/{collection}/objects/{id}",
    params(WriteHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,), ("id" = ObjectId, Path,)),
    request_body = Content,
    responses((status = OK, body = Written), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn put_object(
    Shared(app): Shared<App>,
    Named((tenant, collection, id)): Named<(TenantId, CollectionName, ObjectId)>,
    Requested(request): Requested,
    Body(content): Body<Content>,
) -> Answer<Written> {
    let Content {
        properties,
        vector,
        only_if_version,
        ..
    } = content;
    let upsert = Mutation::Upsert {
        collection,
        id,
        properties,
        vector,
        only_if_version,
    };
    write(&app, &tenant, request, vec![upsert]).await
}

/// Merge into a stored object: a property sent as null is removed.
#[utoipa::path(
    patch,
    path = "/v1/tenants/{tenant}/collections/{collection}/objects/{id}",
    params(WriteHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,), ("id" = ObjectId, Path,)),
    request_body = Changes,
    responses((status = OK, body = Written), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn patch_object(
    Shared(app): Shared<App>,
    Named((tenant, collection, id)): Named<(TenantId, CollectionName, ObjectId)>,
    Requested(request): Requested,
    Body(changes): Body<Changes>,
) -> Answer<Written> {
    let Changes {
        properties,
        vector,
        only_if,
        only_if_version,
        ..
    } = changes;
    let patch = Mutation::Patch {
        collection,
        id,
        properties,
        vector,
        only_if: condition(only_if),
        only_if_version,
    };
    write(&app, &tenant, request, vec![patch]).await
}

/// What a delete of one object may ask: a delete has no body.
#[derive(Debug, Default, serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(deny_unknown_fields)]
pub struct Deleting {
    /// Delete the object only if it is stored and at this version:
    /// `conflict` (409) otherwise, with the version it is at, and
    /// `not_found` (404) if it is not stored.
    #[param(value_type = Option<String>)]
    only_if_version: Option<Version>,
}

/// Deleting an object that is not stored changes nothing, unless the
/// delete is conditional on a version. A write that commits nothing and
/// names no request, one refused for what the tenant holds among them, makes
/// no commit: the node first asks the coordinator whether its writer is
/// still the tenant's, and answers `unavailable` (503), with nothing done,
/// where it is not or the coordinator does not answer, as during an outage
/// of it. A removed tenant is answered 404. Such a write can also be taken
/// into one commit with writes that change something or name a request: if
/// that commit fails, it is answered `uncertain` (503) as they are. So may a
/// write the node has taken in as it gives the tenant up, and has not yet
/// come to ask about.
#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant}/collections/{collection}/objects/{id}",
    params(WriteHeaders, Deleting, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,), ("id" = ObjectId, Path,)),
    responses((status = OK, body = Written), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn delete_object(
    Shared(app): Shared<App>,
    Named((tenant, collection, id)): Named<(TenantId, CollectionName, ObjectId)>,
    Requested(request): Requested,
    Asked(deleting): Asked<Deleting>,
) -> Answer<Written> {
    let delete = Mutation::Delete {
        collection,
        id,
        only_if_version: deleting.only_if_version,
    };
    write(&app, &tenant, request, vec![delete]).await
}

fn hit(hit: Hit<'_>, vectors: Carry) -> Found {
    let version = hit.version();
    let mut found = Found::new(stored(hit.object, Some(hit.vector), vectors, version));
    found.distance = Some(hit.distance);
    found.certainty = hit.certainty;
    found
}

fn scored(scored: Scored<'_>, vectors: Carry) -> Found {
    let version = scored.version();
    let mut found = Found::new(stored(scored.object, scored.vector, vectors, version));
    found.keyword = Some(scored.score);
    found
}

fn fused(fused: Fused<'_>, vectors: Carry) -> Found {
    let version = fused.version();
    let mut found = Found::new(stored(fused.object, fused.vector, vectors, version));
    found.score = Some(fused.score);
    found.distance = fused.distance;
    found.certainty = fused.certainty;
    found.keyword = fused.keyword;
    found
}

/// The reader to search with once a text was embedded with none held
/// (DW-1214): what was let go may have been a copy, which a write of the
/// tenant on this node could not have waited out while a model answered.
/// Refused if the collection was made again meanwhile with another model,
/// whose vectors the text's is not one of.
async fn reader_again(
    app: &App,
    tenant: &TenantId,
    fresh: Freshness,
    collection: &CollectionName,
    embedded: &QueryEmbedding,
    stage: &mut metrics::InParts,
) -> Result<Reader, ApiError> {
    let again = app.node()?.reader_again(tenant, fresh, embedded);
    let reader = stage.timed(again).await?;
    if reader.query_embedding(collection)?.embedding != embedded.embedding {
        return Err(ApiError::unavailable(format!(
            "{collection} was given another embedding model while the text was embedded; \
             ask again"
        ))
        .after(Duration::from_secs(1)));
    }
    Ok(reader)
}

/// The objects nearest a vector, or nearest what a text embeds to.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/collections/{collection}/nearest",
    params(ReadHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    request_body = Nearest,
    responses((status = OK, body = Results), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn nearest(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Fresh(fresh): Fresh,
    viewer: Viewer,
    Body(asked): Body<Nearest>,
) -> Answer<Results> {
    let limit = app.limit(asked.limit)?;
    let carry = Carry::asked(asked.vectors, asked.vector_format);
    let oversample = app.oversample(asked.oversample)?;
    let mut waited = metrics::InParts::of(Stage::Reader);
    let reader = waited.timed(app.node()?.reader(&tenant, fresh)).await?;
    let (reader, vector) = match (asked.vector, &asked.text) {
        (Some(vector), None) => (reader, vector),
        (None, Some(text)) => {
            let embedded = reader.query_embedding(&collection)?;
            drop(reader);
            let vector = metrics::timed(Stage::Embed, embedded.vector(text))
                .await?
                .ok_or_else(|| {
                    ApiError::invalid(format!(
                        "{collection} has no vector for that text; send a vector"
                    ))
                })?;
            let again = reader_again(&app, &tenant, fresh, &collection, &embedded, &mut waited);
            (again.await?, vector)
        }
        _ => return Err(ApiError::invalid("send either a vector or a text")),
    };
    let sampling = app.sampler().cloned();
    let (named, own_oversample) = (collection.clone(), asked.oversample.is_some());
    let (results, drawn) = read_sighted(
        &app,
        &tenant,
        reader,
        move |state, work, split, sighting| {
            let filter = viewer.narrowed(&schema(state, &collection)?, asked.filter);
            let query = VectorQuery {
                vector: &vector,
                limit,
                filter: filter.as_ref(),
                oversample,
                split,
            };
            let hits = state.search_counted(&collection, &query, work)?;
            // A few searches are drawn to be run again, exactly, off this
            // thread: all a search pays is the draw, and for those drawn the
            // ids it found, taken here. The sample is queued after the
            // partition's lock is let go.
            let returned = sampling
                .as_ref()
                .filter(|sampler| sampler.draws())
                .map(|_| {
                    hits.iter()
                        .map(|found| (found.object.id, found.distance))
                        .collect::<Vec<_>>()
                });
            let results: Vec<_> = hits.into_iter().map(|found| hit(found, carry)).collect();
            let drawn = returned.map(|returned| Drawn {
                vector,
                filter,
                limit,
                default_oversample: !own_oversample,
                shortlisted: work.shortlisted > 0,
                returned,
                observer: sighting.observer(),
                position: state.position(),
                generation: sighting.generation,
            });
            Ok((results, drawn))
        },
    )
    .await?;
    if let (Some(sampler), Some(drawn)) = (app.sampler(), drawn) {
        sampler.take(&tenant, &named, drawn);
    }
    Ok(Json(Results::found(results)))
}

/// The objects whose searchable text best matches the words of a text.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/collections/{collection}/keyword",
    params(ReadHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    request_body = Keyword,
    responses((status = OK, body = Results), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn keyword(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Fresh(fresh): Fresh,
    viewer: Viewer,
    Body(asked): Body<Keyword>,
) -> Answer<Results> {
    let limit = app.limit(asked.limit)?;
    let carry = Carry::asked(asked.vectors, asked.vector_format);
    let reader = metrics::timed(Stage::Reader, app.node()?.reader(&tenant, fresh)).await?;
    let results = read(&app, &tenant, reader, move |state, work, _split| {
        let filter = viewer.narrowed(&schema(state, &collection)?, asked.filter);
        let query = Keywords {
            text: &asked.text,
            properties: &weights(&asked.properties),
            limit,
            filter: filter.as_ref(),
        };
        let found = state.keyword_counted(&collection, &query, work)?;
        Ok(found
            .into_iter()
            .map(|found| scored(found, carry))
            .collect())
    })
    .await?;
    Ok(Json(Results::found(results)))
}

/// The objects that best match a text by meaning and by wording together.
/// If the node cannot embed the text, the words alone decide, and the
/// answer says why.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/collections/{collection}/hybrid",
    params(ReadHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    request_body = Hybrid,
    responses((status = OK, body = Results), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn hybrid(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Fresh(fresh): Fresh,
    viewer: Viewer,
    Body(asked): Body<Hybrid>,
) -> Result<(Option<Extension<WordsAlone>>, Json<Results>), ApiError> {
    let limit = app.limit(asked.limit)?;
    let carry = Carry::asked(asked.vectors, asked.vector_format);
    let candidates = app.candidates(asked.candidates)?;
    let oversample = app.hybrid_oversample(asked.oversample, limit)?;
    let alpha = asked.alpha.unwrap_or(DEFAULT_ALPHA);
    let mut waited = metrics::InParts::of(Stage::Reader);
    let reader = waited.timed(app.node()?.reader(&tenant, fresh)).await?;
    let weighs_meaning = alpha > 0.0 && alpha <= 1.0;
    // Why the words alone decide, if the text could not be embedded: as
    // the search would have been refused had it not fallen back.
    let (reader, vector, degraded_by) = match asked.vector {
        Some(vector) => (reader, Some(vector), None),
        None if !weighs_meaning => (reader, None, None),
        None => {
            let embedded = reader.query_embedding(&collection)?;
            drop(reader);
            let made = metrics::timed(Stage::Embed, embedded.vector(&asked.text)).await;
            let (vector, degraded_by) = match made {
                Ok(vector) => (vector, None),
                Err(vellev_node::NodeError::Embed(error)) => {
                    // A fault that stands was said where it was met, once for
                    // as long as it stands; one that may pass is said here.
                    let refused = match error.lasting() {
                        Some(_) => {
                            tracing::debug!(%error, "searching by words alone");
                            Code::ModelUnavailable
                        }
                        None => {
                            tracing::warn!(%error, "searching by words alone");
                            Code::Unavailable
                        }
                    };
                    (None, Some(refused))
                }
                Err(error) => return Err(error.into()),
            };
            let again = reader_again(&app, &tenant, fresh, &collection, &embedded, &mut waited);
            (again.await?, vector, degraded_by)
        }
    };
    let sampling = app.sampler().cloned();
    let (named, own_oversample) = (collection.clone(), asked.oversample.is_some());
    let (results, drawn) = read_sighted(
        &app,
        &tenant,
        reader,
        move |state, work, split, sighting| {
            let filter = viewer.narrowed(&schema(state, &collection)?, asked.filter);
            let query = HybridQuery {
                text: &asked.text,
                vector: vector.as_deref(),
                alpha,
                fusion: asked.fusion,
                properties: &weights(&asked.properties),
                limit,
                candidates,
                filter: filter.as_ref(),
                oversample,
                split,
            };
            let (found, leg) = state.hybrid_with_leg(&collection, &query, work)?;
            let results: Vec<_> = found.into_iter().map(|found| fused(found, carry)).collect();
            // The vector leg is what a sampler measures the recall of, not
            // the fused answer: the leg's own list, and the pool it offered
            // for fusing as the limit of the exact scan to compare it to.
            let drawn = match (&vector, sampling.as_ref()) {
                (Some(_), Some(sampler)) if !leg.is_empty() && sampler.draws() => {
                    vector.map(|vector| Drawn {
                        vector,
                        filter,
                        limit: candidates.max(limit),
                        default_oversample: !own_oversample,
                        shortlisted: work.shortlisted > 0,
                        returned: leg,
                        observer: sighting.observer(),
                        position: state.position(),
                        generation: sighting.generation,
                    })
                }
                _ => None,
            };
            Ok((results, drawn))
        },
    )
    .await?;
    if let (Some(sampler), Some(drawn)) = (app.sampler(), drawn) {
        sampler.take(&tenant, &named, drawn);
    }
    let words_alone =
        (degraded_by == Some(Code::ModelUnavailable)).then_some(Extension(WordsAlone));
    Ok((
        words_alone,
        Json(match degraded_by {
            Some(refused) => Results::by_words(results, refused),
            None => Results::found(results),
        }),
    ))
}

/// One page of a collection in id order.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/collections/{collection}/list",
    params(ReadHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    request_body = Page,
    responses((status = OK, body = Objects), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn list(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Fresh(fresh): Fresh,
    viewer: Viewer,
    Body(page): Body<Page>,
) -> Answer<Objects> {
    let limit = app.limit(page.limit)?;
    let carry = Carry::asked(page.vectors, page.vector_format);
    let reader = metrics::timed(Stage::Reader, app.node()?.reader(&tenant, fresh)).await?;
    read(&app, &tenant, reader, move |state, _work, _split| {
        let filter = viewer.narrowed(&schema(state, &collection)?, page.filter);
        let found = state.list(&collection, filter.as_ref(), page.after, limit + 1)?;
        let next = (found.len() > limit).then(|| found[limit - 1].id());
        let objects = found
            .into_iter()
            .take(limit)
            .map(|found| stored(found.object, found.vector, carry, found.version()))
            .collect();
        Ok(Json(Objects::new(objects, next)))
    })
    .await
}

/// How many objects a collection holds, or how many pass a filter.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant}/collections/{collection}/count",
    params(ReadHeaders, ("tenant" = TenantId, Path,), ("collection" = CollectionName, Path,)),
    request_body = Counting,
    responses((status = OK, body = Counted), (status = "4XX", body = Failure),
        (status = "5XX", body = Failure)
    )
)]
pub async fn count(
    Shared(app): Shared<App>,
    Named((tenant, collection)): Named<(TenantId, CollectionName)>,
    Fresh(fresh): Fresh,
    viewer: Viewer,
    Body(counting): Body<Counting>,
) -> Answer<Counted> {
    let reader = metrics::timed(Stage::Reader, app.node()?.reader(&tenant, fresh)).await?;
    read(&app, &tenant, reader, move |state, _work, _split| {
        let filter = viewer.narrowed(&schema(state, &collection)?, counting.filter);
        let count = match &filter {
            Some(filter) => state.select(&collection, filter)?.len(),
            None => state.count(&collection),
        };
        Ok(Json(Counted::new(count as u64)))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_collection_saying_it_is_backed_up_is_understood() {
        // A collection is what is written back with an `embedding`.
        let kept = serde_json::json!({ "name": "code", "embedding": {} });
        let sent = serde_json::json!({ "name": "code", "embedding": {}, "backup": true });
        assert!(not_understood(&sent, &kept).is_none());
        let misspelt = serde_json::json!({ "name": "code", "embedding": {}, "bakcup": true });
        assert!(not_understood(&misspelt, &kept).is_some());
    }
}
