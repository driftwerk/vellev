//! Failures as the API reports them.

use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::http::header::{RETRY_AFTER, WWW_AUTHENTICATE};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use vellev_api::{Bounded, Code, Failure, Limit, Missing, Problem};
use vellev_core::ModelFault;
use vellev_node::NodeError;
use vellev_storage::coordinator::CoordinatorError;
use vellev_storage::{Capped, Lacking, Over, Refused, StorageError};

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    problem: Problem,
    /// How long to wait before asking again, for a request turned away.
    retry_after: Option<std::time::Duration>,
}

impl ApiError {
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        let status = StatusCode::from_u16(code.status()).expect("every code's status is one");
        Self {
            status,
            problem: Problem::new(code, message),
            retry_after: None,
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(Code::Invalid, message)
    }

    /// A request naming something that does not exist, saying what.
    pub fn not_found(missing: Missing, message: impl Into<String>) -> Self {
        let mut error = Self::new(Code::NotFound, message);
        error.problem.missing = Some(missing);
        error
    }

    /// A request that asks for more of `name` than the most the node
    /// allows, `max`.
    pub fn beyond(name: Bounded, max: u64, message: impl Into<String>) -> Self {
        let mut error = Self::invalid(message);
        error.problem.limit = Some(Limit::new(name, max));
        error
    }

    /// A request whose body is longer than the most the node takes, `max`
    /// bytes.
    pub fn too_large(max: u64, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            ..Self::beyond(Bounded::BodyBytes, max, message)
        }
    }

    /// A body that could not be read as JSON; one longer than `max` bytes
    /// is refused as too large.
    pub fn unreadable(rejection: JsonRejection, max: u64) -> Self {
        match rejection.status() {
            StatusCode::PAYLOAD_TOO_LARGE => Self::too_large(max, rejection.body_text()),
            _ => Self::invalid(rejection.body_text()),
        }
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(Code::Unavailable, message)
    }

    /// Whether what was asked had no effect, and may be asked again.
    pub(crate) fn is_unavailable(&self) -> bool {
        self.problem.code == Code::Unavailable
    }

    /// This failure, with word of how long to wait before asking again.
    pub fn after(self, wait: std::time::Duration) -> Self {
        Self {
            retry_after: Some(wait),
            ..self
        }
    }

    /// This failure, with `wait` to wait where it has none of its own.
    pub(crate) fn or_after(self, wait: std::time::Duration) -> Self {
        Self {
            retry_after: self.retry_after.or(Some(wait)),
            ..self
        }
    }

    /// A request that is invalid in a way HTTP has its own status for.
    pub fn refused(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            ..Self::invalid(message)
        }
    }

    /// What is said when a collection's embedding model cannot be used:
    /// just now, or with `lasting`, by this node until that fault is put
    /// right. The cause goes to the log, not to the caller: it may quote
    /// whatever answered at the address the collection names. The caller
    /// is told only where the fault lies.
    fn unembedded(cause: impl std::fmt::Display, lasting: Option<ModelFault>) -> Self {
        match lasting {
            Some(fault) => {
                // Said at length where it is met, once while it stands;
                // here once a request, for whoever is following one.
                tracing::debug!(%cause, ?fault, "the embedding model cannot be used");
                let mut error = Self::new(
                    Code::ModelUnavailable,
                    "this node cannot use the collection's embedding model as it is set up",
                );
                error.problem.reason = Some(fault.into());
                error
            }
            None => {
                tracing::warn!(%cause, "embedding failed");
                Self::unavailable("the collection's embedding model could not be used just now")
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let Self {
            status,
            problem,
            retry_after,
        } = self;
        let code = problem.code;
        let body = Json(Failure::from(problem));
        match (code, retry_after) {
            (Code::Unauthorized, _) => {
                (status, [(WWW_AUTHENTICATE, "Bearer")], body).into_response()
            }
            (_, Some(wait)) => {
                let seconds = wait.as_secs_f64().ceil().max(1.0).to_string();
                (status, [(RETRY_AFTER, seconds)], body).into_response()
            }
            (_, None) => (status, body).into_response(),
        }
    }
}

/// What kind of failure a storage error is to a caller. Whatever is not
/// the caller's doing and may pass is unavailable; only what should never
/// happen is internal, and that is said without the detail. A commit that
/// failed as a whole, rather than one caller's part of it, may or may not
/// have been recorded.
fn code(error: &StorageError) -> Code {
    use StorageError as E;
    match error {
        E::UnknownCollection(_) | E::UnknownObject { .. } => Code::NotFound,
        E::CollectionExists(_)
        | E::ObjectExists { .. }
        | E::ConditionFailed { .. }
        | E::StaleVersion { .. } => Code::Conflict,
        E::InvalidMutation(_)
        | E::TooMany { .. }
        | E::InvalidQuery(_)
        | E::Schema(_)
        | E::Filter(_)
        | E::Object(_) => Code::Invalid,
        E::Coordinator(CoordinatorError::InvalidArgument(_)) => Code::Internal,
        E::Coordinator(CoordinatorError::Purging { .. }) => Code::Purging,
        E::Coordinator(CoordinatorError::Adopting(_) | CoordinatorError::Unadopted(_)) => {
            Code::Conflict
        }
        E::Coordinator(_)
        | E::Blob { .. }
        | E::NoRoom { .. }
        | E::Embedding { .. }
        | E::Closed
        | E::Restoring
        | E::Unheld(_)
        | E::Diverged { .. } => Code::Unavailable,
        E::Shared(shared) => match shared.root() {
            root if root.refusal().is_some() => code(root),
            E::Restoring | E::Embedding { .. } => Code::Unavailable,
            _ => Code::Uncertain,
        },
        E::Refused(refusal) => match refusal.kind {
            Refused::NotFound => Code::NotFound,
            Refused::Conflict => Code::Conflict,
            Refused::Invalid => Code::Invalid,
        },
        // Not a fault of the node: what the request asks to restore from
        // cannot be, as it is stored, and whoever asked needs to know
        // which backup lacks which file. It names no secret.
        E::BackupLacks { .. } => Code::Conflict,
        // Asked of wrongly, not a fault: there is no such point.
        E::NotShipped { .. } => Code::NotFound,
        E::Missing { .. }
        | E::Corrupt { .. }
        | E::NotCreated { .. }
        | E::Unsent { .. }
        | E::NotListed { .. }
        | E::UnusableRecords { .. }
        | E::UnsupportedVersion { .. }
        | E::Exhausted(_)
        | E::Encode(_)
        | E::Background(_)
        | E::Panicked(_) => Code::Internal,
    }
}

/// What a storage error says does not exist. A refusal answered again as
/// it was says what it kept: nothing, if it was kept by a release from
/// before that was.
fn missing(error: &StorageError) -> Option<Missing> {
    if matches!(error, StorageError::NotShipped { .. }) {
        return Some(Missing::RestorePoint);
    }
    let lacking = match error {
        StorageError::UnknownCollection(_) => Some(Lacking::Collection),
        StorageError::UnknownObject { .. } => Some(Lacking::Object),
        StorageError::Refused(refusal) => refusal.lacking,
        _ => None,
    };
    lacking.map(|lacking| match lacking {
        Lacking::Collection => Missing::Collection,
        Lacking::Object => Missing::Object,
    })
}

/// What a storage error says was asked too much of, and the most there
/// may be of it. A refusal answered again as it was says what it kept.
fn limit(error: &StorageError) -> Option<Limit> {
    let Over { capped, most } = match error {
        StorageError::TooMany { over, .. } => *over,
        StorageError::Refused(refusal) => refusal.over?,
        _ => return None,
    };
    let name = match capped {
        Capped::Deleted => Bounded::Deleted,
    };
    Some(Limit::new(name, most))
}

impl From<StorageError> for ApiError {
    fn from(error: StorageError) -> Self {
        Self::from(&error)
    }
}

impl From<&StorageError> for ApiError {
    fn from(error: &StorageError) -> Self {
        match (code(error), error.root()) {
            (_, StorageError::Embedding { lasting, .. }) => Self::unembedded(error, *lasting),
            (Code::Internal, _) => {
                tracing::error!(%error, "request failed");
                Self::new(Code::Internal, "the node failed to serve the request")
            }
            // How long the purge has left is not known here: asked again as
            // often as a node looks for tenants to purge.
            (Code::Purging, root) => Self::new(Code::Purging, root.to_string())
                .after(vellev_node::PURGES_LOOKED_FOR_EVERY),
            (Code::NotFound, root) => {
                let mut told = Self::new(Code::NotFound, root.to_string());
                told.problem.missing = missing(root);
                told
            }
            (code, root) => {
                // A restore refused for what the backup lacks is the
                // operator's to mend, and the answer is all that says so:
                // no secret is in it.
                if let StorageError::BackupLacks {
                    tenant,
                    backup,
                    file,
                } = root
                {
                    tracing::warn!(%tenant, %backup, file, "a restore was refused: the backup lacks a file");
                }
                let mut told = Self::new(code, root.to_string());
                told.problem.limit = limit(root);
                told.problem.version = root.stored_version();
                told
            }
        }
    }
}

/// How long a backup asked for under a name, while another is made, is told
/// to wait before it asks again.
pub const BACKUP_ASKED_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_secs(5);

impl From<NodeError> for ApiError {
    fn from(error: NodeError) -> Self {
        match error {
            NodeError::UnknownTenant(_) => Self::not_found(Missing::Tenant, error.to_string()),
            NodeError::NoRestorePoint(_) => {
                Self::not_found(Missing::RestorePoint, error.to_string())
            }
            NodeError::UnknownBackup(..) => Self::not_found(Missing::Backup, error.to_string()),
            NodeError::Ahead(_)
            | NodeError::NoBackups
            | NodeError::CannotLeaveOut(_)
            | NodeError::NoSuchModel(_) => Self::invalid(error.to_string()),
            NodeError::Empty(_) => Self::new(Code::Empty, error.to_string()),
            NodeError::NotServedHere { .. } => Self::new(Code::NotServedHere, error.to_string()),
            NodeError::BackingUp(_)
            | NodeError::Restoring(_)
            | NodeError::SetAsideUnnamed { .. }
            | NodeError::NotLost(_)
            | NodeError::NotRestartable(_)
            | NodeError::Keyed(_) => Self::new(Code::Conflict, error.to_string()),
            NodeError::Purging { wait, .. } => {
                Self::new(Code::Purging, error.to_string()).after(wait)
            }
            NodeError::Opening { wait, .. }
            | NodeError::CopyHeld { wait, .. }
            | NodeError::WaitingToReopen { wait, .. } => {
                Self::unavailable(error.to_string()).after(wait)
            }
            NodeError::Reused { .. } | NodeError::ReusedBackup { .. } => {
                Self::refused(StatusCode::UNPROCESSABLE_ENTITY, error.to_string())
            }
            // A backup asked for under a name, while another is made: the
            // first may be its own, so it is to be asked for again, and is
            // not a conflict, which a client takes as final.
            NodeError::BackingUpAgain { .. } => {
                Self::unavailable(error.to_string()).after(BACKUP_ASKED_AGAIN_AFTER)
            }
            NodeError::Elsewhere { .. }
            | NodeError::OlderNode { .. }
            | NodeError::Outdated { .. }
            | NodeError::Stopped
            | NodeError::DatabaseBehind
            | NodeError::DatabaseRenewed
            | NodeError::DatabaseUnchecked(_)
            | NodeError::Busy
            | NodeError::Lost(_)
            | NodeError::OpenStalled(_)
            | NodeError::OpenRefused(_)
            | NodeError::MergeStopped(_)
            | NodeError::ClaimLost(_)
            | NodeError::Behind(_) => Self::unavailable(error.to_string()),
            NodeError::Settings(_) => Self::new(Code::Internal, error.to_string()),
            NodeError::Embed(error) => {
                let lasting = error.lasting();
                Self::unembedded(error, lasting)
            }
            NodeError::Limited { wait, .. }
            | NodeError::Backlogged { wait, .. }
            | NodeError::Full { wait, .. }
            | NodeError::WaitingFull { wait, .. }
            | NodeError::OwnWrites { wait, .. } => Self {
                retry_after: Some(wait),
                ..Self::new(Code::Limited, error.to_string())
            },
            NodeError::OverCapacity { .. } => Self::new(Code::OverCapacity, error.to_string()),
            NodeError::TooLarge { limit, .. } | NodeError::WriteTooLarge { limit, .. } => {
                let message = error.to_string();
                let mut error = Self::new(Code::TooLarge, message);
                error.problem.limit = Some(Limit::new(Bounded::HeldBytes, limit as u64));
                error
            }
            NodeError::Storage(error) => error.into(),
            NodeError::OpenFailed(error) => error.as_ref().into(),
            NodeError::KeyLookup(error) | NodeError::LoadFailed(error) => error.as_ref().into(),
            NodeError::KeyLookupPanicked => {
                Self::new(Code::Internal, "the node failed to serve the request")
            }
        }
    }
}

impl From<PathRejection> for ApiError {
    fn from(rejection: PathRejection) -> Self {
        Self::invalid(rejection.body_text())
    }
}

impl From<QueryRejection> for ApiError {
    fn from(rejection: QueryRejection) -> Self {
        Self::invalid(rejection.body_text())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vellev_api::Reason;
    use vellev_core::{CollectionName, ObjectId, TenantId};
    use vellev_embed::EmbedError;
    use vellev_storage::Refusal;

    use vellev_core::{Bm25, Collection, Distance, Embedding, EmbeddingProvider, NodeId};
    use vellev_embed::Embedders;
    use vellev_node::{Node, OpeningHeld};
    use vellev_storage::blobs::{Blobs, Listed, ObjectBlobs};
    use vellev_storage::coordinator::MemoryCoordinator;
    use vellev_storage::Mutation;

    use super::*;

    fn told(error: impl Into<ApiError>) -> (StatusCode, Code) {
        let ApiError {
            status, problem, ..
        } = error.into();
        (status, problem.code)
    }

    #[test]
    fn a_tenant_the_node_does_not_serve_is_misdirected() {
        let refused = NodeError::NotServedHere {
            tenant: TenantId::new("code").unwrap(),
        };
        assert_eq!(
            told(refused),
            (StatusCode::MISDIRECTED_REQUEST, Code::NotServedHere)
        );
    }

    /// DW-1214. A read told of the load it waited on is answered as the one
    /// that loaded: by what failed, with no time to wait.
    #[test]
    fn a_failed_load_is_answered_as_the_storage_error_it_is() {
        let answered = |error| {
            let ApiError {
                status,
                problem,
                retry_after,
            } = NodeError::LoadFailed(Arc::new(error)).into();
            (status, problem.code, retry_after)
        };
        let unfetched = StorageError::Blob {
            key: "acme/0/log/1".into(),
            source: "connection reset".into(),
        };
        assert_eq!(
            answered(unfetched),
            (StatusCode::SERVICE_UNAVAILABLE, Code::Unavailable, None)
        );
        let gone = StorageError::Missing {
            key: "acme/0/log/1".into(),
        };
        assert_eq!(
            answered(gone),
            (StatusCode::INTERNAL_SERVER_ERROR, Code::Internal, None)
        );
    }

    /// What a node at capacity says of a write (DW-1052): that it may be
    /// sent again, and when.
    #[test]
    fn a_write_there_is_no_memory_for_is_refused_for_now_and_says_to_try_again() {
        let refused = NodeError::Full {
            tenant: TenantId::new("code").unwrap(),
            wait: std::time::Duration::from_secs(1),
            why: "the node has no memory for more writes now",
        };
        let ApiError {
            status,
            problem,
            retry_after,
        } = refused.into();
        assert_eq!(
            (status, problem.code, retry_after),
            (
                StatusCode::TOO_MANY_REQUESTS,
                Code::Limited,
                Some(std::time::Duration::from_secs(1))
            )
        );
        assert!(problem.message.contains("try again"), "{problem:?}");
    }

    #[test]
    fn a_commit_refused_for_an_adoption_is_a_conflict_and_one_by_a_lease_moved_on_is_not() {
        let tenant = || TenantId::new("acme").unwrap();
        let conflict = (StatusCode::CONFLICT, Code::Conflict);
        let coordinator = StorageError::Coordinator;
        assert_eq!(
            told(coordinator(CoordinatorError::Adopting(tenant()))),
            conflict
        );
        assert_eq!(
            told(coordinator(CoordinatorError::Unadopted(tenant()))),
            conflict
        );
        let key = vellev_storage::coordinator::PartitionKey {
            tenant: tenant(),
            partition: vellev_core::Partition::DEFAULT,
        };
        let generation = vellev_storage::coordinator::Generation;
        let fenced = CoordinatorError::Fenced {
            key,
            held: generation(1),
            current: generation(2),
        };
        assert_eq!(
            told(coordinator(fenced)),
            (StatusCode::SERVICE_UNAVAILABLE, Code::Unavailable)
        );
    }

    /// A restore whose right to read a backup ran out is told alike
    /// however it is said: as the claim lost, or as the right the store's
    /// work found unheld. Either way it may be asked again.
    #[test]
    fn a_right_run_out_is_unavailable_as_a_claim_lost_is() {
        let acme = || TenantId::new("acme").unwrap();
        let unavailable = (StatusCode::SERVICE_UNAVAILABLE, Code::Unavailable);
        assert_eq!(told(NodeError::ClaimLost(acme())), unavailable);
        let unheld = NodeError::Storage(StorageError::Unheld(acme()));
        assert_eq!(told(unheld), unavailable);
    }

    #[test]
    fn a_point_that_was_never_shipped_is_not_found_and_damage_to_what_was_is_not_told() {
        let never = StorageError::NotShipped {
            reason: "no link of position 9 was shipped".into(),
        };
        let ApiError {
            status, problem, ..
        } = NodeError::Storage(never).into();
        assert_eq!(
            (status, problem.code, problem.missing),
            (
                StatusCode::NOT_FOUND,
                Code::NotFound,
                Some(Missing::RestorePoint)
            )
        );
        assert!(problem.message.contains("position 9"), "{problem:?}");
    }

    /// Everything logged while it is listened for, each line led by its level.
    #[derive(Clone, Default)]
    struct Warned(Arc<std::sync::Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warned {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push_str(&format!(" {}={value:?}", field.name()));
                }
            }
            let mut fields = Fields(event.metadata().level().to_string());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }

    #[test]
    fn a_restore_refused_for_a_file_its_backup_lacks_is_logged_at_warn_by_tenant_backup_and_file() {
        use tracing_subscriber::layer::SubscriberExt;
        let backup = uuid::Uuid::new_v4();
        let lacks = StorageError::BackupLacks {
            tenant: TenantId::new("acme").unwrap(),
            backup,
            file: "acme/0/segment/1.segment".into(),
        };
        let warned = Warned::default();
        tracing::subscriber::with_default(
            tracing_subscriber::registry().with(warned.clone()),
            || {
                let _ = ApiError::from(&lacks);
            },
        );
        let said = warned.0.lock().unwrap().clone();
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].starts_with("WARN "), "{said:?}");
        for part in ["acme", &backup.to_string(), "acme/0/segment/1.segment"] {
            assert!(said[0].contains(part), "{part} not in {said:?}");
        }
        // A refusal that is not this one logs nothing at all.
        let other = Warned::default();
        tracing::subscriber::with_default(
            tracing_subscriber::registry().with(other.clone()),
            || {
                // Answered as a conflict too, by the same arm, and not this
                // refusal.
                let _ = ApiError::from(StorageError::CollectionExists(
                    CollectionName::new("notes").unwrap(),
                ));
            },
        );
        let logged = other.0.lock().unwrap().clone();
        assert!(logged.is_empty(), "{logged:?}");
    }

    #[test]
    fn a_backup_lacking_a_file_is_a_conflict_that_says_which_and_a_corrupt_file_is_not_told() {
        let backup = uuid::Uuid::new_v4();
        let lacks = StorageError::BackupLacks {
            tenant: TenantId::new("acme").unwrap(),
            backup,
            file: "acme/0/segment/1.segment".into(),
        };
        let ApiError {
            status, problem, ..
        } = lacks.into();
        assert_eq!(
            (status, problem.code),
            (StatusCode::CONFLICT, Code::Conflict)
        );
        assert!(problem.message.contains(&backup.to_string()), "{problem:?}");
        assert!(
            problem.message.contains("acme/0/segment/1.segment"),
            "{problem:?}"
        );

        let corrupt = StorageError::Corrupt {
            key: "acme/0/segment/1.segment".into(),
            reason: "its checksum is another".into(),
        };
        let ApiError {
            status, problem, ..
        } = corrupt.into();
        assert_eq!(
            (status, problem.code),
            (StatusCode::INTERNAL_SERVER_ERROR, Code::Internal)
        );
        assert!(!problem.message.contains("segment"), "{problem:?}");
    }

    #[test]
    fn work_that_panicked_is_answered_as_work_that_did_not_finish() {
        for failure in [StorageError::Background, StorageError::Panicked] {
            assert_eq!(
                told(failure("gone".into())),
                (StatusCode::INTERNAL_SERVER_ERROR, Code::Internal)
            );
            let shared = StorageError::Shared(Arc::new(failure("gone".into())));
            assert_eq!(told(shared).1, Code::Uncertain);
        }
    }

    #[test]
    fn a_commit_that_failed_as_a_whole_is_uncertain_and_one_callers_refusal_is_not() {
        let blob = || StorageError::Blob {
            key: "k".into(),
            source: "connection reset".into(),
        };
        let unavailable = (StatusCode::SERVICE_UNAVAILABLE, Code::Unavailable);
        let uncertain = (StatusCode::SERVICE_UNAVAILABLE, Code::Uncertain);
        assert_eq!(told(StorageError::Shared(Arc::new(blob()))), uncertain);
        assert_eq!(
            told(StorageError::Shared(Arc::new(StorageError::Closed))),
            uncertain
        );
        assert_eq!(told(StorageError::Closed), unavailable);
        assert_eq!(told(blob()), unavailable);
        let unsent = StorageError::Unsent {
            key: "k".into(),
            reason: "too large".into(),
        };
        let internal = (StatusCode::INTERNAL_SERVER_ERROR, Code::Internal);
        assert_eq!(told(unsent), internal);
        let unembedded = || StorageError::Embedding {
            model: "m".into(),
            reason: "away".into(),
            lasting: None,
        };
        assert_eq!(told(unembedded()), unavailable);
        assert_eq!(
            told(StorageError::Shared(Arc::new(unembedded()))),
            unavailable
        );
        assert_eq!(
            told(StorageError::Shared(Arc::new(StorageError::Restoring))),
            unavailable
        );
    }

    #[test]
    fn a_request_reused_for_another_restore_is_unprocessable_and_final() {
        let reused = NodeError::Reused {
            tenant: vellev_core::TenantId::new("acme").unwrap(),
            request: vellev_core::RequestId::generate(),
        };
        let ApiError {
            status, problem, ..
        } = reused.into();
        assert_eq!(
            (status, problem.code),
            (StatusCode::UNPROCESSABLE_ENTITY, Code::Invalid)
        );
    }

    #[test]
    fn a_backup_asked_for_under_a_name_while_another_is_made_is_to_be_asked_again() {
        let request = vellev_core::RequestId::generate();
        let again = NodeError::BackingUpAgain {
            tenant: vellev_core::TenantId::new("acme").unwrap(),
            request,
        };
        let said = again.to_string();
        let ApiError {
            status,
            problem,
            retry_after,
        } = again.into();
        assert_eq!(
            (status, problem.code, retry_after),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Code::Unavailable,
                Some(std::time::Duration::from_secs(5))
            ),
            "{said}"
        );
        assert!(problem.message.contains(&request.to_string()), "{said}");
    }

    #[test]
    fn a_name_asked_for_another_backup_than_it_made_is_unprocessable() {
        let reused = NodeError::ReusedBackup {
            tenant: vellev_core::TenantId::new("acme").unwrap(),
            request: vellev_core::RequestId::generate(),
        };
        let ApiError {
            status, problem, ..
        } = reused.into();
        assert_eq!(
            (status, problem.code),
            (StatusCode::UNPROCESSABLE_ENTITY, Code::Invalid)
        );
    }

    #[test]
    fn a_tenant_being_restored_or_backed_up_is_a_conflict_and_not_a_node_to_ask_again() {
        let acme = || vellev_core::TenantId::new("acme").unwrap();
        for busy in [NodeError::Restoring(acme()), NodeError::BackingUp(acme())] {
            let said = busy.to_string();
            let ApiError {
                status,
                problem,
                retry_after,
            } = busy.into();
            assert_eq!(
                (status, problem.code, retry_after),
                (StatusCode::CONFLICT, Code::Conflict, None),
                "{said}"
            );
            assert_eq!(problem.message, said);
        }
    }

    #[test]
    fn a_request_to_delete_too_many_says_the_most_it_may_however_it_is_told() {
        let most = Over {
            capped: Capped::Deleted,
            most: 8_192,
        };
        let said = |error: StorageError| {
            let told = ApiError::from(error);
            (told.status, told.problem.code, told.problem.limit)
        };
        let too_many = || StorageError::TooMany {
            over: most,
            message: "a delete takes a limit of 1 to 8192".into(),
        };
        let refused = (
            StatusCode::BAD_REQUEST,
            Code::Invalid,
            Some(Limit::new(Bounded::Deleted, 8_192)),
        );
        assert_eq!(said(too_many()), refused);
        // To every caller of the commit it was refused in, and to one
        // asking again by the same name, who is answered from what was
        // kept of it.
        assert_eq!(said(StorageError::Shared(Arc::new(too_many()))), refused);
        let kept = too_many().refusal().expect("the request's own doing");
        assert_eq!(kept.over, Some(most));
        assert_eq!(said(StorageError::Refused(kept.clone())), refused);
        let from_before = vellev_storage::Refusal { over: None, ..kept };
        assert_eq!(
            said(StorageError::Refused(from_before)),
            (StatusCode::BAD_REQUEST, Code::Invalid, None),
            "kept by a release from before the most was"
        );
        let other = StorageError::InvalidMutation("a delete needs a condition".into());
        assert_eq!(said(other).2, None);
    }

    #[test]
    fn a_shared_failure_that_is_a_refusal_is_told_as_that_refusal() {
        let told = |error: StorageError| ApiError::from(error).problem.code;
        let exists =
            StorageError::CollectionExists(vellev_core::CollectionName::new("notes").unwrap());
        assert_eq!(told(StorageError::Shared(Arc::new(exists))), Code::Conflict);
        let refused = StorageError::Refused(vellev_storage::Refusal {
            kind: Refused::NotFound,
            message: "object 7 does not exist in notes".into(),
            lacking: None,
            over: None,
            version: None,
        });
        let nested = StorageError::Shared(Arc::new(StorageError::Shared(Arc::new(refused))));
        assert_eq!(told(nested), Code::NotFound);
        let invalid = StorageError::InvalidMutation("no such property".into());
        assert_eq!(told(StorageError::Shared(Arc::new(invalid))), Code::Invalid);
    }

    #[test]
    fn a_model_the_node_cannot_use_is_final_and_one_failing_for_now_is_not() {
        let model_unavailable = (StatusCode::NOT_IMPLEMENTED, Code::ModelUnavailable);
        let unavailable = (StatusCode::SERVICE_UNAVAILABLE, Code::Unavailable);
        let lasting = || StorageError::Embedding {
            model: "m".into(),
            reason: "401 Unauthorized".into(),
            lasting: Some(ModelFault::Setup),
        };
        assert_eq!(told(lasting()), model_unavailable);
        assert_eq!(
            told(StorageError::Shared(Arc::new(lasting()))),
            model_unavailable,
            "not uncertain: the commit failed before it was made"
        );
        assert_eq!(told(NodeError::Storage(lasting())), model_unavailable);
        let unsupported = EmbedError::Unsupported("acme/unheard-of cannot be run locally".into());
        assert_eq!(told(NodeError::Embed(unsupported)), model_unavailable);
        let failed = EmbedError::Failed {
            model: "m".into(),
            reason: "503 Service Unavailable".into(),
        };
        assert_eq!(told(NodeError::Embed(failed)), unavailable);

        let reason = |error: ApiError| error.problem.reason;
        assert_eq!(reason(lasting().into()), Some(Reason::Setup));
        let unsupported = || EmbedError::Unsupported("acme/unheard-of cannot be run".into());
        assert_eq!(
            reason(NodeError::Embed(unsupported()).into()),
            Some(Reason::Build)
        );
        let elsewhere = EmbedError::Unusable {
            model: "m".into(),
            reason: "model_not_found".into(),
            fault: ModelFault::Provider,
        };
        assert_eq!(
            reason(NodeError::Embed(elsewhere).into()),
            Some(Reason::Provider)
        );
        let passing = EmbedError::Failed {
            model: "m".into(),
            reason: "503".into(),
        };
        assert_eq!(reason(NodeError::Embed(passing).into()), None);
        let ApiError { problem, .. } = lasting().into();
        assert_eq!(
            problem.message,
            "this node cannot use the collection's embedding model as it is set up",
            "the cause stays in the log"
        );
    }

    #[test]
    fn a_failure_to_find_says_what_is_missing_when_it_is_known() {
        let missing = |error: ApiError| (error.status, error.problem.missing);
        let tenant = TenantId::new("acme").unwrap();
        let collection = CollectionName::new("notes").unwrap();
        let not_found = StatusCode::NOT_FOUND;
        assert_eq!(
            missing(NodeError::UnknownTenant(tenant.clone()).into()),
            (not_found, Some(Missing::Tenant))
        );
        assert_eq!(
            missing(NodeError::NoRestorePoint(tenant.clone()).into()),
            (not_found, Some(Missing::RestorePoint))
        );
        assert_eq!(
            missing(NodeError::UnknownBackup(tenant, uuid::Uuid::nil()).into()),
            (not_found, Some(Missing::Backup))
        );
        let unknown = || StorageError::UnknownCollection(collection.clone());
        assert_eq!(
            missing(unknown().into()),
            (not_found, Some(Missing::Collection))
        );
        // A refusal shared with whoever sent the same request again is the
        // request's own doing, and the same however often it is told: it
        // says what is missing to each of them.
        assert_eq!(
            missing(StorageError::Shared(Arc::new(unknown())).into()),
            (not_found, Some(Missing::Collection))
        );
        let lost = CoordinatorError::backend(std::io::Error::other("connection reset"));
        assert_eq!(
            missing(StorageError::Shared(Arc::new(lost.into())).into()),
            (StatusCode::SERVICE_UNAVAILABLE, None),
            "a commit failed as a whole is uncertain, and says nothing missing"
        );
        let object = StorageError::UnknownObject {
            collection: collection.clone(),
            id: ObjectId(uuid::Uuid::nil()),
        };
        assert_eq!(missing(object.into()), (not_found, Some(Missing::Object)));
        let answered_again = |lacking| {
            StorageError::Refused(Refusal {
                kind: Refused::NotFound,
                message: format!("collection {collection} does not exist"),
                lacking,
                over: None,
                version: None,
            })
        };
        assert_eq!(
            missing(answered_again(Some(Lacking::Collection)).into()),
            (not_found, Some(Missing::Collection))
        );
        assert_eq!(
            missing(answered_again(Some(Lacking::Object)).into()),
            (not_found, Some(Missing::Object))
        );
        assert_eq!(
            missing(answered_again(None).into()),
            (not_found, None),
            "kept by a release from before what was missing was"
        );
        assert_eq!(
            missing(StorageError::Closed.into()),
            (StatusCode::SERVICE_UNAVAILABLE, None)
        );
    }

    /// The error the lookup is made to fail with.
    type Failure = fn(String) -> StorageError;

    /// A store that fails its reads while told to, or says the files read
    /// are not there.
    #[derive(Debug)]
    struct Failing {
        inner: Arc<dyn Blobs>,
        with: std::sync::Mutex<Option<Failure>>,
    }

    #[async_trait::async_trait]
    impl Blobs for Failing {
        async fn put(&self, key: &str, bytes: bytes::Bytes) -> vellev_storage::Result<()> {
            self.inner.put(key, bytes).await
        }
        async fn get(&self, key: &str) -> vellev_storage::Result<bytes::Bytes> {
            let with = *self.with.lock().unwrap();
            match with {
                Some(failure) => Err(failure(key.to_string())),
                None => self.inner.get(key).await,
            }
        }
        async fn list(&self, prefix: &str) -> vellev_storage::Result<Vec<Listed>> {
            self.inner.list(prefix).await
        }
        async fn delete(&self, key: &str) -> vellev_storage::Result<()> {
            self.inner.delete(key).await
        }
    }

    /// Callers that share an opening that fails are answered as one that
    /// opens alone is: no write of theirs was begun, so none is uncertain.
    #[tokio::test]
    async fn a_failed_opening_is_answered_the_same_shared_or_alone() {
        let unreachable: fn(String) -> StorageError = |key| StorageError::Blob {
            key,
            source: "the store did not answer".into(),
        };
        let missing: fn(String) -> StorageError = |key| StorageError::Missing { key };
        for (failure, expected) in [(unreachable, Code::Unavailable), (missing, Code::Internal)] {
            let coordinator = Arc::new(MemoryCoordinator::default());
            let memory = Arc::new(object_store::memory::InMemory::new());
            let store = Arc::new(Failing {
                inner: Arc::new(ObjectBlobs::new(memory)),
                with: Default::default(),
            });
            let node = || {
                let settings = vellev_node::Settings {
                    warm: None,
                    ..vellev_node::Settings::new(NodeId::generate("node"))
                };
                Node::new(
                    coordinator.clone(),
                    store.clone(),
                    Arc::new(Embedders::new(Default::default())),
                    settings,
                )
            };
            let acme = TenantId::new("acme").unwrap();
            let first = node();
            first.create_tenant(&acme).await.unwrap();
            let held = first.tenant(&acme).await.unwrap();
            let notes = Collection {
                name: CollectionName::new("notes").unwrap(),
                properties: vec![],
                embedding: Embedding {
                    provider: EmbeddingProvider::None,
                    model: "stand-in".into(),
                    dimensions: 2,
                    query_prefix: None,
                    document_prefix: None,
                    properties: vec![],
                },
                distance: Distance::Cosine,
                bm25: Bm25::default(),
                access_rule: None,
                backup: true,
            };
            // Committed, and in no segment: what the next to open reads.
            held.write(vec![Mutation::CreateCollection(Box::new(notes))])
                .await
                .unwrap();
            first.shutdown().await;
            *store.with.lock().unwrap() = Some(failure);

            let alone = node().tenant(&acme).await.expect_err("it opened");
            let alone = told(alone);
            assert_eq!(alone.1, expected);

            let shared = node();
            shared.hold_openings(OpeningHeld::Waiting);
            let caller = || {
                let (node, acme) = (shared.clone(), acme.clone());
                tokio::spawn(async move { node.tenant(&acme).await.expect_err("it opened") })
            };
            let callers = [caller(), caller()];
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            shared.hold_openings(OpeningHeld::Not);
            for caller in callers {
                assert_eq!(told(caller.await.unwrap()), alone);
            }
        }
    }
}
