//! `verify_due`: work for the verification role that should not wait for
//! a lap. Any role may add to it; only the verification role takes from it.
//!
//! Several connections write many rows at once here. Each write takes its
//! rows in DID order, so two of them can wait for each other but never in
//! a circle. A new bulk write must do the same.

use anyhow::{Context, Result};
use tokio_postgres::GenericClient;

/// What is to be done.
pub const KIND_HANDLE: i16 = 0;
pub const KIND_DOCUMENT: i16 = 1;

/// Why, which is also its priority: the tens digit is the level, and a
/// lower number is served first.
pub const REASON_CLAIM: i16 = 10;
/// A consumer looked the account up, or asked for it to be refreshed.
pub const REASON_LOOKUP: i16 = 20;
pub const REASON_REFRESH_ASKED: i16 = 21;
/// It was in a batch lookup.
pub const REASON_BATCH: i16 = 30;
pub const REASON_EVENT: i16 = 31;
pub const REASON_WALK: i16 = 32;
pub const REASON_RETRY: i16 = 40;
pub const REASON_CONFIRM: i16 = 41;
pub const REASON_LAP_OVERFLOW: i16 = 42;
pub const REASON_RECHECK: i16 = 43;
pub const REASON_REFRESH: i16 = 50;

pub struct Item<'a> {
    pub did: &'a [u8],
    pub kind: i16,
    /// For a document fetch: the identity is known to have a repo.
    pub listed: bool,
    /// For a handle check: the handle's registrable domain, if the caller
    /// has it. It lets the queue be read past a domain that has no room.
    pub domain: Option<&'a str>,
}

/// Queue work. A row that already exists keeps the sooner reason and the
/// earlier time, and a `listed` mark is never lost. A changed claim drops
/// the domain a row had: it was the old claim's.
pub async fn push(db: &impl GenericClient, reason: i16, items: &[Item<'_>]) -> Result<u64> {
    if items.is_empty() {
        return Ok(0);
    }
    let dids: Vec<&[u8]> = items.iter().map(|i| i.did).collect();
    let kinds: Vec<i16> = items.iter().map(|i| i.kind).collect();
    let listed: Vec<bool> = items.iter().map(|i| i.listed).collect();
    let domains: Vec<Option<&str>> = items.iter().map(|i| i.domain).collect();
    db.execute(
        "INSERT INTO verify_due (kind, reason, listed, did, domain) \
         SELECT k, $4::int2, bool_or(l), d, max(dm) FROM UNNEST($1::bytea[], $2::int2[], $3::bool[], $5::text[]) AS t(d, k, l, dm) GROUP BY d, k ORDER BY d, k \
         ON CONFLICT (did, kind) DO UPDATE SET reason = LEAST(verify_due.reason, EXCLUDED.reason), \
             due_at = LEAST(verify_due.due_at, EXCLUDED.due_at), listed = verify_due.listed OR EXCLUDED.listed, \
             domain = CASE WHEN $4::int2 = $6::int2 THEN EXCLUDED.domain ELSE COALESCE(EXCLUDED.domain, verify_due.domain) END",
        &[&dids, &kinds, &listed, &reason, &domains, &REASON_CLAIM],
    )
    .await
    .context("queueing work")
}

/// Drop queued handle checks.
pub async fn drop_handles(db: &impl GenericClient, dids: &[Vec<u8>]) -> Result<u64> {
    if dids.is_empty() {
        return Ok(0);
    }
    db.execute(
        "WITH held AS (SELECT did FROM verify_due WHERE kind = $2 AND did = ANY($1) ORDER BY did FOR UPDATE) \
         DELETE FROM verify_due v USING held h WHERE v.did = h.did AND v.kind = $2",
        &[&dids, &KIND_HANDLE],
    )
    .await
    .context("dropping queued checks")
}

/// Note the registrable domain of queued handle checks, one per DID.
pub async fn set_domains(
    db: &impl GenericClient,
    dids: &[Vec<u8>],
    domains: &[String],
) -> Result<u64> {
    if dids.is_empty() {
        return Ok(0);
    }
    db.execute(
        "WITH held AS (SELECT did FROM verify_due WHERE kind = $3 AND did = ANY($1) ORDER BY did FOR UPDATE) \
         UPDATE verify_due v SET domain = t.domain \
         FROM held h JOIN UNNEST($1::bytea[], $2::text[]) AS t(did, domain) ON t.did = h.did \
         WHERE v.did = h.did AND v.kind = $3",
        &[&dids, &domains, &KIND_HANDLE],
    )
    .await
    .context("noting the domains of queued checks")
}

/// How many rows are queued for one reason, counted no further than `cap`.
pub async fn depth(db: &impl GenericClient, reason: i16, cap: i64) -> Result<i64> {
    let row = db
        .query_one(
            "SELECT count(*) FROM (SELECT 1 FROM verify_due WHERE kind IN (0, 1) AND reason = $1 LIMIT $2) x",
            &[&reason, &cap],
        )
        .await
        .context("measuring the queue")?;
    Ok(row.get(0))
}
