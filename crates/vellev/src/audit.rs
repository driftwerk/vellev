//! Who an admin key is, for the audit log: a name an operator gave it, or
//! its place in the configured list. A key, a part of one or a hash of one
//! is never a label, so a label can be logged.

use std::sync::Arc;

use eyre::{bail, Result};

/// The longest name an admin key may be given.
pub const NAME_LONGEST: usize = 32;

/// What an admin key is called in the audit log.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AdminLabel(Arc<str>);

impl AdminLabel {
    /// The label of the key in place `place` (from 1) when it has no name.
    pub fn unnamed(place: usize) -> Self {
        Self(format!("admin-{place}").into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for AdminLabel {
    type Err = eyre::Report;

    /// A label from a name, as the configuration checks one.
    fn from_str(name: &str) -> Result<Self> {
        Ok(labels(&[name.to_string()], 1)?.remove(0))
    }
}

impl std::fmt::Display for AdminLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// The labels of `keys` admin keys, `names` being the names given, in the
/// order of the keys, as many as the operator chose to name or none. A key
/// with no name is `admin-N`, N its place in the list from 1.
///
/// A refusal says which name by its place, never by what it holds: a key
/// put where a name belongs must not be printed back.
pub fn labels(names: &[String], keys: usize) -> Result<Vec<AdminLabel>> {
    if names.len() > keys {
        bail!(
            "{} names are given for {keys} admin key{}: a name is given to each key, in the order of the keys",
            names.len(),
            if keys == 1 { "" } else { "s" },
        );
    }
    let mut labels: Vec<String> = Vec::with_capacity(keys);
    for place in 0..keys {
        let named = names
            .get(place)
            .map(|name| name.trim())
            .filter(|name| !name.is_empty());
        labels.push(match named {
            Some(name) => {
                let safe = name.len() <= NAME_LONGEST
                    && name
                        .bytes()
                        .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_'));
                if !safe {
                    bail!(
                        "admin key name {} is not at most {NAME_LONGEST} characters of a-z, 0-9, - and _",
                        place + 1
                    );
                }
                name.to_string()
            }
            None => AdminLabel::unnamed(place + 1).to_string(),
        });
    }
    for (later, label) in labels.iter().enumerate() {
        if let Some(earlier) = labels[..later].iter().position(|other| other == label) {
            bail!(
                "the admin keys {} and {} would both be called the same in the audit log: names are unique, and `admin-N` is the label of the Nth key when it has no name",
                earlier + 1,
                later + 1
            );
        }
    }
    Ok(labels
        .into_iter()
        .map(|label| AdminLabel(label.into()))
        .collect())
}

/// Who a request came from, as the node found out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Actor {
    Admin(AdminLabel),
    /// A tenant's key, reaching this tenant.
    Tenant(vellev_core::TenantId),
    /// A key that is no admin's and no tenant's.
    Unknown,
}

impl std::fmt::Display for Actor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admin(label) => label.fmt(f),
            Self::Tenant(tenant) => write!(f, "tenant:{tenant}"),
            Self::Unknown => f.write_str("unknown"),
        }
    }
}

/// Where the layer that audits a request is told who made it by the one
/// that finds out, whichever way that ends: a refusal has an actor too.
#[derive(Debug, Clone, Default)]
pub struct ActorSlot(Arc<std::sync::Mutex<Option<Actor>>>);

impl ActorSlot {
    pub fn set(&self, actor: Actor) {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(actor);
    }

    pub fn get(&self) -> Option<Actor> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

/// How a request ended, as a word, from its answer's status.
pub fn outcome(status: u16) -> &'static str {
    match status {
        200..=299 => "ok",
        401 => "unauthorized",
        403 => "forbidden",
        404 => "not_found",
        400..=499 => "refused",
        _ => "error",
    }
}

/// The tenant an admin route's path names, or none for the routes of
/// tenants as a whole.
pub fn tenant_named(path: &str) -> &str {
    path.strip_prefix("/v1/tenants/")
        .and_then(|rest| rest.split('/').next())
        .unwrap_or("")
}

/// How many requests of the kinds that are no audit event the node has met.
#[derive(Debug, Default)]
pub struct Counts {
    /// Requests with no key at all.
    pub unauthenticated: std::sync::atomic::AtomicU64,
    /// Requests with a key that is nobody's.
    pub unknown_key: std::sync::atomic::AtomicU64,
}

/// Lets one thing through a second, and says how many it kept back since:
/// so that a flood of requests no one is accountable for writes one line a
/// second and not one each.
#[derive(Debug)]
pub struct Limiter {
    every: std::time::Duration,
    state: std::sync::Mutex<(Option<std::time::Instant>, u64)>,
}

impl Limiter {
    pub fn new(every: std::time::Duration) -> Self {
        Self {
            every,
            state: std::sync::Mutex::new((None, 0)),
        }
    }

    /// `Some(skipped)` if a line may be written now, with the number kept
    /// back since the last; `None` if it may not.
    pub fn allow(&self, now: std::time::Instant) -> Option<u64> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match state.0 {
            Some(last) if now.saturating_duration_since(last) < self.every => {
                state.1 += 1;
                None
            }
            _ => {
                state.0 = Some(now);
                Some(std::mem::take(&mut state.1))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn shown(labels: Vec<AdminLabel>) -> Vec<String> {
        labels.iter().map(|label| label.to_string()).collect()
    }

    #[test]
    fn a_key_with_no_name_is_its_place_in_the_list() {
        assert_eq!(
            shown(labels(&[], 3).unwrap()),
            ["admin-1", "admin-2", "admin-3"]
        );
    }

    #[test]
    fn names_are_given_in_the_order_of_the_keys_and_may_be_fewer() {
        let got = labels(&names(&["ops", "ci"]), 3).unwrap();
        assert_eq!(shown(got), ["ops", "ci", "admin-3"]);
    }

    #[test]
    fn an_empty_name_leaves_its_key_unnamed() {
        let got = labels(&names(&["", "ci"]), 2).unwrap();
        assert_eq!(shown(got), ["admin-1", "ci"]);
    }

    #[test]
    fn more_names_than_keys_is_refused_with_the_reason() {
        let said = labels(&names(&["a", "b"]), 1).unwrap_err().to_string();
        assert!(
            said.contains("2 names") && said.contains("1 admin key"),
            "{said}"
        );
    }

    #[test]
    fn a_name_given_twice_is_refused_naming_it() {
        let said = labels(&names(&["ops", "ops"]), 2).unwrap_err().to_string();
        assert!(
            said.contains("keys 1 and 2") && said.contains("unique"),
            "{said}"
        );
    }

    #[test]
    fn a_name_that_is_also_an_unnamed_keys_label_is_refused() {
        let said = labels(&names(&["admin-2"]), 2).unwrap_err().to_string();
        assert!(
            said.contains("keys 1 and 2") && said.contains("admin-N"),
            "{said}"
        );
    }

    #[test]
    fn a_name_outside_the_safe_characters_or_too_long_is_refused() {
        for bad in ["Ops", "a b", "ops,ci", "o\tps", "é", "a=b", "a:b", "ops/ci"] {
            let said = labels(&names(&[bad]), 1).unwrap_err().to_string();
            assert!(said.contains("a-z"), "{bad:?}: {said}");
        }
        let long = "a".repeat(NAME_LONGEST + 1);
        assert!(labels(&names(&[&long]), 1).is_err());
        let longest = "a".repeat(NAME_LONGEST);
        assert!(labels(&names(&[&longest]), 1).is_ok());
    }

    #[test]
    fn a_refusal_never_repeats_what_could_be_a_key() {
        // A key put in the names' place by mistake is refused without being
        // printed back.
        let key = "sk-0123456789abcdefSECRET";
        let said = labels(&names(&[key]), 1).unwrap_err().to_string();
        assert!(
            !said.contains("SECRET") && !said.contains("sk-0123"),
            "{said}"
        );
    }

    #[test]
    fn a_line_is_let_through_once_a_second_and_the_rest_are_counted_for_the_next() {
        use std::time::{Duration, Instant};
        let limiter = Limiter::new(Duration::from_secs(1));
        let start = Instant::now();
        assert_eq!(limiter.allow(start), Some(0));
        for n in 1..=3 {
            assert_eq!(limiter.allow(start + Duration::from_millis(100 * n)), None);
        }
        assert_eq!(limiter.allow(start + Duration::from_millis(999)), None);
        assert_eq!(limiter.allow(start + Duration::from_millis(1_000)), Some(4));
        assert_eq!(limiter.allow(start + Duration::from_millis(2_500)), Some(0));
    }

    #[test]
    fn outcomes_and_tenants_are_read_from_the_status_and_the_path() {
        assert_eq!(
            [200, 204, 401, 403, 404, 409, 429, 500, 503].map(outcome),
            [
                "ok",
                "ok",
                "unauthorized",
                "forbidden",
                "not_found",
                "refused",
                "refused",
                "error",
                "error"
            ]
        );
        assert_eq!(tenant_named("/v1/tenants"), "");
        assert_eq!(tenant_named("/v1/tenants/acme"), "acme");
        assert_eq!(tenant_named("/v1/tenants/acme/keys/x"), "acme");
    }
}
