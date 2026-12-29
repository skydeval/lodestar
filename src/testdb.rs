//! A Postgres database for the tests that need one. Set
//! `LODESTAR_TEST_DATABASE_URL` to a database the tests may create schemas
//! in. Without it those tests return at once and pass: the unit tests run
//! anywhere, and CI sets the variable.

use std::sync::atomic::{AtomicU32, Ordering};

use tokio_postgres::Client;

static NEXT: AtomicU32 = AtomicU32::new(0);

/// A connection whose search path is a new, empty schema of its own, or
/// None when no test database is configured.
pub async fn empty() -> Option<Client> {
    let url = std::env::var("LODESTAR_TEST_DATABASE_URL").ok()?;
    let client = crate::db::connect(&url)
        .await
        .expect("connecting to the test database");
    let schema = format!(
        "test_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}; SET search_path TO {schema}"
        ))
        .await
        .expect("creating a test schema");
    Some(client)
}

/// As `empty`, with lodestar's schema created in it.
pub async fn fresh() -> Option<Client> {
    let client = empty().await?;
    crate::db::init(&client)
        .await
        .expect("creating lodestar's schema");
    Some(client)
}

/// Another connection to the schema `client` works in.
pub async fn beside(client: &Client) -> Client {
    let url = std::env::var("LODESTAR_TEST_DATABASE_URL").expect("a test database is configured");
    let schema: String = client
        .query_one("SELECT current_schema()::text", &[])
        .await
        .expect("reading the test schema")
        .get(0);
    let other = crate::db::connect(&url)
        .await
        .expect("connecting to the test database");
    other
        .batch_execute(&format!("SET search_path TO {schema}"))
        .await
        .expect("entering the test schema");
    other
}

/// Wait until `client`'s backend, by its process number, waits for a lock.
pub async fn blocked(watcher: &Client, pid: i32) {
    for _ in 0..500 {
        let waiting: bool = watcher
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
                &[&pid],
            )
            .await
            .expect("reading the locks")
            .get(0);
        if waiting {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the writer never waited");
}

pub async fn pid(client: &Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("reading the process number")
        .get(0)
}
