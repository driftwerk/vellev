//! What the node makes of its database URL before sqlx reads it, so that
//! nothing in it is logged, and so that with `--secrets-fd` it is the whole
//! of how Postgres is reached.
//!
//! sqlx (0.9.1) logs the name and the value of a query parameter it doesn't
//! know, and quotes an `sslmode` it can't read in its error. It also starts
//! from the `PG*` variables and `~/.pgpass`, and lets the URL override them.

use std::borrow::Cow;
use std::net::{IpAddr, Ipv6Addr};
use std::str::FromStr;

use eyre::{bail, eyre, Result};
use percent_encoding::percent_decode_str;
use sqlx::postgres::PgConnectOptions;
use url::Url;
use zeroize::Zeroize;

/// The query parameters sqlx reads: those of its `parse_from_url`, and
/// `options[name]`.
const READ: [&str; 18] = [
    "sslmode",
    "ssl-mode",
    "sslrootcert",
    "ssl-root-cert",
    "ssl-ca",
    "sslcert",
    "ssl-cert",
    "sslkey",
    "ssl-key",
    "statement-cache-capacity",
    "host",
    "hostaddr",
    "port",
    "dbname",
    "user",
    "password",
    "application_name",
    "options",
];

/// Parameters other Postgres clients take and sqlx doesn't: safe to name
/// when ignored. Any other name may be a piece of a secret.
const NAMED: [&str; 12] = [
    "channel_binding",
    "connect_timeout",
    "gssencmode",
    "keepalives",
    "sslcrl",
    "sslnegotiation",
    "sslpassword",
    "sslsni",
    "target_session_attrs",
    "tcp_user_timeout",
    "schema",
    "pgbouncer",
];

const SSL_MODES: [&str; 6] = [
    "disable",
    "allow",
    "prefer",
    "require",
    "verify-ca",
    "verify-full",
];

/// The variables sqlx reads its connection from.
const VARIABLES: [&str; 13] = [
    "PGHOST",
    "PGHOSTADDR",
    "PGPORT",
    "PGUSER",
    "PGPASSWORD",
    "PGPASSFILE",
    "PGDATABASE",
    "PGSSLMODE",
    "PGSSLROOTCERT",
    "PGSSLCERT",
    "PGSSLKEY",
    "PGAPPNAME",
    "PGOPTIONS",
];

/// Whether sqlx reads the query parameter `name`: one without its `]` it
/// passes over, and may be a password cut short by a '?'.
fn read(name: &str) -> bool {
    READ.contains(&name) || (name.starts_with("options[") && name.ends_with(']'))
}

/// Refuses an address to connect to, `url`'s `hostaddr` or `PGHOSTADDR`
/// (read by `var`), that sqlx (0.9) would not go by, where `url` names no
/// host. Its default host, or a `PGHOST` that is a directory, is a local
/// socket, which it takes before the address; and a `PGHOSTADDR` that is no
/// IP address it drops. Either way the node could reach another database than
/// the one meant.
fn address_named(url: &str, var: impl Fn(&str) -> Option<String>) -> Result<()> {
    let parsed = Url::parse(url).map_err(|e| eyre!("VELLEV_DATABASE_URL isn't a URL: {e}"))?;
    let has = |wanted: &str| parsed.query_pairs().any(|(name, _)| name == wanted);
    if parsed.host_str().is_some() || has("host") {
        return Ok(());
    }
    let from_environment = var("PGHOSTADDR").filter(|address| !address.is_empty());
    if from_environment
        .as_ref()
        .is_some_and(|address| address.parse::<IpAddr>().is_err())
    {
        bail!("PGHOSTADDR isn't an IP address; a host name goes in PGHOST or the URL");
    }
    let addressed = from_environment.is_some() || has("hostaddr");
    if addressed && !var("PGHOST").is_some_and(|host| !host.starts_with('/')) {
        bail!(
            "hostaddr or PGHOSTADDR is set and no host is named: name the host too, \
             or a local Postgres may be reached instead"
        );
    }
    Ok(())
}

/// `url` as sqlx is to be given it: without the parameters it doesn't read,
/// each warned of. Unchanged when it has none. What is refused is refused
/// without repeating any of it.
pub fn for_driver(url: &str) -> Result<Cow<'_, str>> {
    let url = bare_address(only_what_is_read(url)?)?;
    usable(&url)?;
    Ok(url)
}

/// Refuses what sqlx would fail on only once connecting, and be retried
/// with for ever. Its error is dropped, so that nothing of the URL is in ours.
fn usable(url: &str) -> Result<()> {
    let options = PgConnectOptions::from_str(url)
        .map_err(|_| eyre!("VELLEV_DATABASE_URL can't be read by the database driver"))?;
    // libpq takes a list of hosts; sqlx looks the whole of it up as one name.
    if many_hosts(&options) {
        bail!("VELLEV_DATABASE_URL (or PGHOST) names more than one host; the node takes one");
    }
    if options.get_port() == 0 {
        bail!("VELLEV_DATABASE_URL's port is 0");
    }
    Ok(())
}

/// Refuses a part of `url` that sqlx (0.9.1) can't read, or reads as other
/// than what was written, naming the part and repeating none of it. It takes
/// a query's percent-encoding that isn't UTF-8 with U+FFFD in its place,
/// never decodes a host's, and ends a setting sent to Postgres at a NUL, so
/// each would be retried with for ever. A parameter given twice is judged
/// each time, though sqlx goes by the last.
fn readable(url: &Url, var: impl Fn(&str) -> Option<String>) -> Result<()> {
    let text = |part: &str, raw: &str| match percent_decode_str(raw).decode_utf8() {
        Ok(decoded) if decoded.contains('\0') => {
            Err(eyre!("VELLEV_DATABASE_URL's {part} has a NUL character"))
        }
        Ok(_) => Ok(()),
        Err(_) => Err(eyre!(
            "VELLEV_DATABASE_URL's {part} has percent-encoding that isn't UTF-8"
        )),
    };
    text("user name", url.username())?;
    text("password", url.password().unwrap_or_default())?;
    text("database name", url.path())?;
    // With an address to connect to, no TLS and a password, the host's name
    // is not used: it is otherwise looked up, checked or matched in
    // `~/.pgpass`.
    let parameter = |wanted: &[&str]| {
        url.query_pairs()
            .filter(|(name, _)| wanted.contains(&&**name))
            .last()
            .map(|(_, value)| value.into_owned())
    };
    // sqlx drops a `PGHOSTADDR` that is no IP address.
    let addressed = parameter(&["hostaddr"])
        .or_else(|| var("PGHOSTADDR").filter(|address| address.parse::<IpAddr>().is_ok()));
    let tls = parameter(&["sslmode", "ssl-mode"]).or_else(|| var("PGSSLMODE"));
    let password = url.password().is_some()
        || parameter(&["password"]).is_some()
        || var("PGPASSWORD").is_some();
    let host_unused = addressed.is_some()
        && password
        && tls.is_some_and(|mode| {
            mode.eq_ignore_ascii_case("disable") || mode.eq_ignore_ascii_case("allow")
        });
    if let Some(host) = url.host_str() {
        // A socket's directory is the one host sqlx decodes.
        if percent_decode_str(host).next() == Some(b'/') {
            text("host", host)?;
        } else if host.contains('%') && !host_unused && parameter(&["host"]).is_none() {
            bail!(
                "VELLEV_DATABASE_URL's host has percent-encoding or letters outside ASCII, \
                 which the driver doesn't decode: write it in plain ASCII"
            );
        }
    }
    for pair in url.query().unwrap_or_default().split('&') {
        let Some((name, value)) = url::form_urlencoded::parse(pair.as_bytes()).next() else {
            continue;
        };
        if !read(&name) {
            continue;
        }
        // An `options[name]` is named without the name, which is the URL's.
        let part = READ.into_iter().find(|known| *known == name);
        let part = part.unwrap_or("options");
        let (raw_name, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        text(part, raw_name)?;
        text(part, raw_value)?;
        let empty = value.is_empty() && (part == "user" || part == "host" && !host_unused);
        if empty {
            bail!("VELLEV_DATABASE_URL's {part} is empty");
        }
        // A `host` parameter that is no socket's directory is looked up as
        // it reads once decoded: no port is taken from it, and it isn't
        // converted to ASCII.
        if part == "host" && !value.starts_with('/') && !host_unused {
            // A ':' or '%' is an IPv6 address's, the '%' before its zone.
            if !value.is_ascii() || value.contains('%') && !value.contains(':') {
                bail!(
                    "VELLEV_DATABASE_URL's host has percent-encoding or letters outside ASCII, \
                     which the driver doesn't decode: write it in plain ASCII"
                );
            }
            // A list of hosts is left to be refused as one.
            if value.contains(':') && !value.contains(',') && !is_ipv6(&value) {
                bail!(
                    "VELLEV_DATABASE_URL's host has a ':' and is no IPv6 address: \
                     a port goes in port, and a zone after '%' can't be empty"
                );
            }
        }
        let parsed = match part {
            "port" => value.parse::<u16>().is_ok(),
            "hostaddr" => value.parse::<IpAddr>().is_ok(),
            "statement-cache-capacity" => value.parse::<usize>().is_ok(),
            _ => true,
        };
        if !parsed {
            bail!("VELLEV_DATABASE_URL's {part} can't be read");
        }
    }
    Ok(())
}

/// Whether `host` is an IPv6 address, bracketed or not, with or without a
/// zone.
fn is_ipv6(host: &str) -> bool {
    let bare = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'));
    let bare = bare.unwrap_or(host);
    let (address, zone) = match bare.split_once('%') {
        Some((address, zone)) => (address, Some(zone)),
        None => (bare, None),
    };
    let zoned = |zone: &str| !zone.is_empty() && !zone.contains('%');
    address.parse::<Ipv6Addr>().is_ok() && zone.is_none_or(zoned)
}

/// sqlx looks a URL's `[address]` up in `~/.pgpass` with its brackets, which
/// libpq doesn't; given again as `host`, the address goes without.
fn bare_address(url: Cow<'_, str>) -> Result<Cow<'_, str>> {
    let mut parsed = Url::parse(&url).map_err(|e| eyre!("VELLEV_DATABASE_URL isn't a URL: {e}"))?;
    let Some(address) = parsed
        .host_str()
        .and_then(|host| host.strip_prefix('[')?.strip_suffix(']'))
        .map(str::to_owned)
    else {
        return Ok(url);
    };
    if parsed.query_pairs().any(|(name, _)| name == "host") {
        return Ok(url);
    }
    parsed.query_pairs_mut().append_pair("host", &address);
    Ok(Cow::Owned(parsed.into()))
}

/// Whether the host is a list. One starting with '/', as `PGHOST` may give
/// it, is a socket's directory.
fn many_hosts(options: &PgConnectOptions) -> bool {
    let host = options.get_host();
    options.get_socket().is_none() && !host.starts_with('/') && host.contains(',')
}

fn only_what_is_read(url: &str) -> Result<Cow<'_, str>> {
    let mut parsed = Url::parse(url).map_err(|e| eyre!("VELLEV_DATABASE_URL isn't a URL: {e}"))?;
    // A `/`, `?` or `#` left unencoded in a password ends the URL's
    // authority early, and the rest of the password is then read as a name
    // that Postgres or a log would repeat.
    if parsed.fragment().is_some() || parsed.path().contains('@') {
        bail!(
            "VELLEV_DATABASE_URL has a '#', or an '@' after the host: \
             a '/', '?' or '#' in a user name or password must be percent-encoded"
        );
    }
    // The same, where the password was cut short by a '?': what follows it,
    // the '@' with it, reads as a parameter nothing takes.
    let cut_short = parsed.query().is_some_and(|query| {
        url::form_urlencoded::parse(query.as_bytes()).any(|(name, value)| {
            // No setting's name holds an '@', while the ']' of an IPv6 host
            // can close an `options[`.
            name.contains('@') || (value.contains('@') && !read(&name) && !NAMED.contains(&&*name))
        })
    });
    if cut_short {
        bail!(
            "VELLEV_DATABASE_URL has an '@' in a parameter the node doesn't read: \
             a '/', '?' or '#' in a user name or password must be percent-encoded"
        );
    }
    readable(&parsed, |name| std::env::var(name).ok())?;
    address_named(url, |name| std::env::var(name).ok())?;
    let Some(query) = parsed.query() else {
        return Ok(Cow::Borrowed(url));
    };
    let mut kept = Vec::new();
    let mut ignored = false;
    for part in query.split('&').filter(|part| !part.is_empty()) {
        let Some((name, value)) = url::form_urlencoded::parse(part.as_bytes()).next() else {
            continue;
        };
        if matches!(&*name, "sslmode" | "ssl-mode")
            && !SSL_MODES
                .iter()
                .any(|mode| value.eq_ignore_ascii_case(mode))
        {
            bail!(
                "VELLEV_DATABASE_URL's sslmode is none of {}",
                SSL_MODES.join(", ")
            );
        }
        if read(&name) {
            kept.push(part);
            continue;
        }
        ignored = true;
        match NAMED.iter().find(|known| **known == name) {
            Some(parameter) => tracing::warn!(
                parameter,
                "ignoring a database URL parameter the node doesn't read"
            ),
            None => tracing::warn!(
                "ignoring a database URL parameter the node doesn't read (not repeated)"
            ),
        }
    }
    if !ignored {
        return Ok(Cow::Borrowed(url));
    }
    let kept = kept.join("&");
    parsed.set_query((!kept.is_empty()).then_some(&kept));
    Ok(Cow::Owned(parsed.into()))
}

/// Makes `url`, handed over on a pipe, all that the driver goes by:
/// refused while a `PG*` variable the driver reads is set (`set` says which
/// are), and, having no password, given an empty one, so that none is looked
/// for in `~/.pgpass`. A `url` replaced is wiped, as is the parsed copy.
pub fn alone(url: &mut String, set: impl Fn(&str) -> bool) -> Result<()> {
    if let Some(name) = VARIABLES.iter().find(|name| set(name)) {
        bail!(
            "{name} is set; with --secrets-fd the database is reached by \
             VELLEV_DATABASE_URL alone, so unset it"
        );
    }
    let parsed = Url::parse(url).map_err(|e| eyre!("VELLEV_DATABASE_URL isn't a URL: {e}"))?;
    let has_password =
        parsed.password().is_some() || parsed.query_pairs().any(|(name, _)| name == "password");
    let query = parsed.query().is_some();
    String::from(parsed).zeroize();
    if has_password {
        return Ok(());
    }
    // Written here into room made for it, as the parser's buffer, growing,
    // would free a copy unwiped. What the parser trims off the end goes
    // first, and a fragment stays last.
    let given = url.trim_end_matches(|c: char| c <= ' ');
    let (before, fragment) = given.split_at(given.find('#').unwrap_or(given.len()));
    let parameter = if query { "&password=" } else { "?password=" };
    let mut with = String::with_capacity(given.len() + parameter.len());
    with.extend([before, parameter, fragment]);
    url.zeroize();
    *url = with;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_of_parameters_sqlx_reads_is_left_as_it_is() {
        for url in [
            "postgres://u:p%40ss@h:5432/db",
            "postgres://u@h/db?password=a@b",
            "postgres://u@h/db?options[search_path]=a@b",
            "postgres://u@h/db?options%5Bsearch_path%5D=a@b",
            "postgres://u@h/db?sslmode=Require&options[search_path]=a&options=-c%20x%3D1",
            "postgres:///db?host=/var/run/postgresql&user=u",
        ] {
            assert_eq!(for_driver(url).unwrap(), url);
        }
    }

    #[test]
    fn only_what_sqlx_reads_is_kept() {
        let url = "postgres://u:p@h/db?channel_binding=require&sslmode=require&x-fixture=1";
        assert_eq!(
            for_driver(url).unwrap(),
            "postgres://u:p@h/db?sslmode=require"
        );
        assert_eq!(
            for_driver("postgres://h/db?connect_timeout=3").unwrap(),
            "postgres://h/db"
        );
    }

    #[test]
    fn what_is_refused_is_not_repeated() {
        for url in [
            "no url pw-fixture",
            "postgres://u:pw-fixture@h:x/db",
            "postgres://u:1/pw-fixture@h/db",
            "postgres://u:1#pw-fixture@h/db",
            "postgres://h:5432/pw-fixture?rest@db/x",
            "postgres://u:?pw-fixture@db/x",
            "postgres://u:?options[pw-fixture@db/x",
            "postgres://u:1?options[pw-fixture@db/x",
            "postgres://u:1?options[pw-fixture@[::1]",
            "postgres://u:?options[pw-fixture@[::1],[::2]",
            "postgres://u@h/db?ssl%6dode=pw-fixture",
        ] {
            let refused = format!("{:#}", for_driver(url).unwrap_err());
            assert!(!refused.contains("pw-fixture"), "{refused}");
        }
    }

    #[test]
    fn an_address_without_a_host_named_is_refused() {
        let none = |_: &str| None;
        let ip = |name: &str| (name == "PGHOSTADDR").then(|| "10.0.0.5".to_owned());
        let named = |name: &str| (name == "PGHOSTADDR").then(|| "db.internal".to_owned());
        let both = |name: &str| match name {
            "PGHOSTADDR" => Some("10.0.0.5".to_owned()),
            "PGHOST" => Some("db".to_owned()),
            _ => None,
        };
        assert!(address_named("postgres:///db?hostaddr=10.0.0.5", none).is_err());
        assert!(address_named("postgres:///db", ip).is_err());
        // The URL names the host, which the driver goes by.
        assert!(address_named("postgres://db/x", named).is_ok());
        assert!(address_named("postgres:///db", named).is_err());
        let empty = |name: &str| (name == "PGHOSTADDR").then(String::new);
        assert!(address_named("postgres:///db", empty).is_ok());
        // A socket directory in PGHOST is taken before the address.
        let socket = |name: &str| match name {
            "PGHOSTADDR" => Some("10.0.0.5".to_owned()),
            "PGHOST" => Some("/var/run/postgresql".to_owned()),
            _ => None,
        };
        assert!(address_named("postgres:///db", socket).is_err());
        let directory = |name: &str| (name == "PGHOST").then(|| "/run/pg".to_owned());
        assert!(address_named("postgres:///db?hostaddr=10.0.0.5", directory).is_err());
        assert!(address_named("postgres://db/x", socket).is_ok());
        // As the node asks it.
        assert!(for_driver("postgres:///db?hostaddr=10.0.0.5").is_err());
        assert!(address_named("postgres:///db", none).is_ok());
        assert!(address_named("postgres://db/x?hostaddr=10.0.0.5", none).is_ok());
        assert!(address_named("postgres:///db?host=db&hostaddr=10.0.0.5", none).is_ok());
        assert!(address_named("postgres:///db", both).is_ok());
        assert!(address_named("postgres://db/x", ip).is_ok());
    }

    #[test]
    fn a_url_the_driver_cannot_use_is_refused() {
        for url in [
            "postgres://u:pw-fixture@h/db?port=",
            "postgres://u:pw-fixture@h/db?port=pw-fixture",
            "postgres://u:pw-fixture@h/db?hostaddr=pw-fixture",
            "postgres://u:pw-fixture@h/db?statement-cache-capacity=pw-fixture",
            "postgres://u:pw-fixture%ff@h/db",
            "postgres://pw-fixture%ff@h/db",
            "postgres://u@h/pw-fixture%ff",
            "postgres://u:pw-fixture@h1,h2/db",
            "postgres://u:pw-fixture@h/db?host=h1,h2",
            "postgres://u:pw-fixture@h:0/db",
            "postgres://u:pw-fixture@h/db?port=0",
        ] {
            let refused = format!("{:#}", for_driver(url).expect_err(url));
            assert!(!refused.contains("pw-fixture"), "{refused}");
        }
    }

    #[test]
    fn what_the_driver_cannot_use_is_named() {
        for (url, part) in [
            ("postgres://u:pw-fixture@h/db?port=", "port"),
            ("postgres://u:pw-fixture@h/db?port=pw-fixture", "port"),
            ("postgres://u:pw-fixture@h/db?port=70000", "port"),
            ("postgres://u:pw-fixture@h/db?port=5432&port=x", "port"),
            (
                "postgres://u:pw-fixture@h/db?hostaddr=pw-fixture",
                "hostaddr",
            ),
            ("postgres:///db?hostaddr=pw-fixture", "hostaddr"),
            (
                "postgres://u:pw-fixture@h/db?statement-cache-capacity=pw-fixture",
                "statement-cache-capacity",
            ),
            (
                "postgres://u:pw-fixture@h/db?statement-cache-capacity=-1",
                "statement-cache-capacity",
            ),
            ("postgres://pw-fixture%ff@h/db", "user name"),
            ("postgres://u:pw-fixture%ff@h/db", "password"),
            ("postgres://u:pw-fixture@h/pw-fixture%ff", "database name"),
            ("postgres://u:pw-fixture@pw-fixture%ff/db", "host"),
            ("postgres://u:pw-fixture@%2Fpw-fixture%ff/db", "host"),
            // The driver looks an encoded host up as it is written.
            ("postgres://u:pw-fixture@h1%2Ch2/db", "host"),
            ("postgres://u:pw-fixture@bücher.example/db", "host"),
            (
                "postgres://u:pw-fixture@h%31/db?hostaddr=10.0.0.5&sslmode=require",
                "host",
            ),
            ("postgres:///db?password=pw-fixture&host=", "host"),
            (
                "postgres:///db?password=pw-fixture&host=b%C3%BCcher.example",
                "host",
            ),
            ("postgres:///db?password=pw-fixture&host=h%2531", "host"),
            (
                "postgres:///db?password=pw-fixture&host=db.internal:5432",
                "host",
            ),
            (
                "postgres:///db?password=pw-fixture&host=db%2531:5432",
                "host",
            ),
            ("postgres:///db?password=pw-fixture&host=fe80::1%25", "host"),
            ("postgres://u:pw-fixture@h/db?user=", "user"),
            ("postgres://pw-fixture%00@h/db", "user name"),
            ("postgres://u:pw-fixture%00@h/db", "password"),
            ("postgres://u:pw-fixture@h/pw-fixture%00", "database name"),
            ("postgres://u:pw-fixture@h/db?user=a%00b", "user"),
            (
                "postgres://u:pw-fixture@h/db?application_name=a%00b",
                "application_name",
            ),
            (
                "postgres://u:pw-fixture@h/db?options[search_path]=a%00b",
                "options",
            ),
            ("postgres://u:pw-fixture@h:0/db", "port"),
            ("postgres://u:pw-fixture@h/db?port=0", "port"),
            // sqlx reads each of these with U+FFFD for what isn't UTF-8.
            ("postgres://u@h/db?password=pw-fixture%ff", "password"),
            ("postgres://u:pw-fixture@h/db?user=%ff", "user"),
            ("postgres://u:pw-fixture@h/db?dbname=%ff", "dbname"),
            ("postgres://u:pw-fixture@h/db?host=%ff", "host"),
            (
                "postgres://u:pw-fixture@h/db?sslrootcert=%ff",
                "sslrootcert",
            ),
            (
                "postgres://u:pw-fixture@h/db?options=pw-fixture%ff",
                "options",
            ),
            (
                "postgres://u:pw-fixture@h/db?options[search_path]=%ff",
                "options",
            ),
            (
                "postgres://u:pw-fixture@h/db?options[pw-fixture%ff]=a",
                "options",
            ),
        ] {
            let refused = format!("{:#}", for_driver(url).expect_err(url));
            let named = format!("VELLEV_DATABASE_URL's {part} ");
            assert!(refused.starts_with(&named), "{url}: {refused}");
            assert!(!refused.contains("pw-fixture"), "{refused}");
        }
    }

    #[test]
    fn an_encoded_host_is_taken_only_where_nothing_goes_by_it() {
        let url = |text: &str| Url::parse(text).unwrap();
        let unused = url("postgres://u:p@h%31/db?sslmode=disable");
        let variable = |name: &'static str, value: &'static str| {
            move |asked: &str| (asked == name).then(|| value.to_owned())
        };
        assert!(readable(&unused, variable("PGHOSTADDR", "10.0.0.5")).is_ok());
        // sqlx drops these, and goes by the name.
        for dropped in ["", "db.internal"] {
            assert!(readable(&unused, variable("PGHOSTADDR", dropped)).is_err());
        }
        // With no password, `~/.pgpass` is matched by the host.
        let none = |_: &str| None;
        let bare = url("postgres://u@h%31/db?hostaddr=10.0.0.5&sslmode=disable");
        assert!(readable(&bare, none).is_err());
        assert!(readable(&bare, variable("PGPASSWORD", "p")).is_ok());
    }

    #[test]
    fn a_list_of_hosts_is_named_as_such() {
        for url in [
            "postgres://u:pw-fixture@h1,h2/db",
            "postgres://u:pw-fixture@h/db?host=h1,h2",
            "postgres:///db?password=pw-fixture&host=h1:5432,h2:5432",
            "postgres:///db?password=pw-fixture&host=[::1],[::2]",
        ] {
            let refused = format!("{:#}", for_driver(url).expect_err(url));
            assert!(refused.contains("more than one host"), "{refused}");
            assert!(!refused.contains("pw-fixture"), "{refused}");
        }
    }

    /// The kinds of URL the README and the docs give.
    #[test]
    fn a_good_url_still_passes() {
        for url in [
            "postgres://vellev:vellev@127.0.0.1:54329/vellev",
            "postgres://vellev:vellev@postgres:5432/vellev",
            "postgresql://u:p%40ss%2F%3F%23@db.internal/db",
            "postgres://u:caf%C3%A9@db.internal/caf%C3%A9",
            "postgres://u@db.internal/db?password=caf%C3%A9",
            "postgres://u:p@[fd00::1]:5432/db?sslmode=verify-full",
            "postgres://u:p@db.internal/db?sslmode=verify-ca&sslrootcert=/etc/ca.pem",
            "postgres://u:p@db.internal/db?hostaddr=10.0.0.5",
            "postgres:///db?host=db.internal&hostaddr=fd00::1&port=6432",
            "postgres:///db?host=/var/run/postgresql&user=u",
            "postgres://u@%2Fvar%2Frun%2Fpostgresql/db",
            "postgres://u:p@h/db?options[search_path]=a%20b&statement-cache-capacity=0",
            // With an address to go to, no TLS and a password, the host's
            // name is not used.
            "postgres://u:p@b%C3%BCcher.example/db?hostaddr=10.0.0.5&sslmode=disable",
            // An IPv6 address as a parameter, bracketed, bare or with a zone.
            "postgres:///db?user=u&password=p&host=[fd00::1]",
            "postgres:///db?user=u&password=p&host=fd00::1",
            "postgres:///db?user=u&password=p&host=fe80::1%25eth0",
            // A host named as a parameter is gone by, not the one before it.
            "postgres://u:p@%ff/db?host=db.internal",
            // What the node doesn't read is ignored, not judged.
            "postgres://u:p@h/db?connect_timeout=%ff",
        ] {
            assert!(for_driver(url).is_ok(), "{url}");
        }
    }

    #[test]
    fn a_socket_in_a_directory_with_a_comma_is_taken() {
        for url in [
            "postgres://u@%2Fvar%2Frun%2Fa,b/db",
            "postgres:///db?host=/var/run/a,b",
        ] {
            assert_eq!(for_driver(url).unwrap(), url);
        }
    }

    #[test]
    fn a_bracketed_address_reaches_the_driver_without_its_brackets() {
        for url in [
            "postgres://u:p@[::1]:5432/db?sslmode=require",
            "postgres://u:p@[fd00::1]/db",
        ] {
            let given = for_driver(url).unwrap();
            let host = PgConnectOptions::from_str(&given).unwrap();
            assert!(!host.get_host().starts_with('['), "{given}");
        }
        let url = "postgres://u:p@[::1]/db?host=h";
        assert_eq!(for_driver(url).unwrap(), url);
        // An address beside it leaves the host the name `~/.pgpass` is
        // matched by.
        let given = for_driver("postgres://u:p@[::1]/db?hostaddr=::1").unwrap();
        let options = PgConnectOptions::from_str(&given).unwrap();
        assert_eq!(options.get_host(), "::1");
    }

    #[test]
    fn a_comma_in_a_socket_directory_is_not_a_list_of_hosts() {
        // As PGHOST gives it: a host, which sqlx takes for a socket.
        let options = PgConnectOptions::new_without_pgpass();
        assert!(!many_hosts(&options.clone().host("/var/run/a,b")));
        assert!(many_hosts(&options.host("h1,h2")));
    }

    fn made_alone(url: &str) -> String {
        let mut url = url.to_owned();
        alone(&mut url, |_| false).unwrap();
        url
    }

    #[test]
    fn a_url_alone_keeps_its_password_and_is_given_an_empty_one_without() {
        for url in ["postgres://u:p@h/db", "postgres://u@h/db?password=p"] {
            assert_eq!(made_alone(url), url);
        }
        assert_eq!(
            made_alone("postgres://u@h/db"),
            "postgres://u@h/db?password="
        );
        assert_eq!(
            made_alone("postgres://u@h/db?sslmode=disable"),
            "postgres://u@h/db?sslmode=disable&password="
        );
    }

    #[test]
    fn a_url_is_not_alone_beside_a_variable_sqlx_reads() {
        for name in VARIABLES {
            let mut url = String::from("postgres://u:p@h/db");
            let refused = alone(&mut url, |set| set == name).unwrap_err();
            assert!(refused.to_string().starts_with(&format!("{name} is set")));
        }
    }
}
