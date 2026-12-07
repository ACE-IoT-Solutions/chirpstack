use std::sync::{LazyLock, RwLock};
use std::time::Instant;

use anyhow::Result;
use tracing::{error, info};

use crate::monitoring::prometheus;
use diesel::{ConnectionError, ConnectionResult};
use diesel_async::AsyncPgConnection;
use diesel_async::pooled_connection::deadpool::{Object as DeadpoolObject, Pool as DeadpoolPool};
use diesel_async::pooled_connection::{
    AsyncDieselConnectionManager, ManagerConfig, RecyclingMethod,
};
use futures::{FutureExt, future::BoxFuture};
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};

use crate::config;
use crate::helpers::tls::get_root_certs;

pub type AsyncPgPool = DeadpoolPool<AsyncPgConnection>;
type PooledConnection = DeadpoolObject<AsyncPgConnection>;

// All storage calls made by one durable worker use the same SQL transaction.
// Tokio task-local scope is deliberately not inherited by spawned tasks.
tokio::task_local! {
    static WORK_CONNECTION: std::sync::Arc<tokio::sync::Mutex<PooledConnection>>;
}

pub enum AsyncPgPoolConnection {
    Pool(PooledConnection),
    Work(tokio::sync::OwnedMutexGuard<PooledConnection>),
}

impl std::ops::Deref for AsyncPgPoolConnection {
    type Target = AsyncPgConnection;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Pool(c) => c,
            Self::Work(c) => c,
        }
    }
}
impl std::ops::DerefMut for AsyncPgPoolConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Pool(c) => c,
            Self::Work(c) => c,
        }
    }
}

pub async fn work_transaction<T>(work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    use diesel_async::{AsyncConnection, SimpleAsyncConnection, TransactionManager};
    type Manager = <AsyncPgConnection as AsyncConnection>::TransactionManager;
    anyhow::ensure!(
        WORK_CONNECTION.try_with(|_| ()).is_err(),
        "Nested work transaction"
    );
    let mut c = get_async_db_pool()?.get().await?;
    Manager::begin_transaction(&mut *c).await?;
    c.batch_execute("SET LOCAL statement_timeout='5s'; SET LOCAL idle_in_transaction_session_timeout='6s'; SET LOCAL transaction_timeout='25s'").await?;
    let c = std::sync::Arc::new(tokio::sync::Mutex::new(c));
    let result = WORK_CONNECTION.scope(c.clone(), work).await;
    let mut guard = c.lock().await;
    match result {
        Ok(value) => {
            Manager::commit_transaction(&mut **guard).await?;
            Ok(value)
        }
        Err(error) => {
            Manager::rollback_transaction(&mut **guard).await?;
            Err(error)
        }
    }
    // On cancellation, Diesel's open-transaction state makes the pool discard
    // this connection instead of returning an uncommitted transaction to users.
}

static ASYNC_PG_POOL: LazyLock<RwLock<Option<AsyncPgPool>>> = LazyLock::new(|| RwLock::new(None));
static STORAGE_PG_CONN_GET: LazyLock<Histogram> = LazyLock::new(|| {
    let histogram = Histogram::new(exponential_buckets(0.001, 2.0, 12));
    prometheus::register(
        "storage_pg_conn_get_duration_seconds",
        "Time between requesting a PostgreSQL connection and the connection-pool returning it",
        histogram.clone(),
    );
    histogram
});

pub fn setup(conf: &config::Postgresql) -> Result<()> {
    info!("Setting up PostgreSQL connection pool");
    let mut config = ManagerConfig::default();
    config.custom_setup = Box::new(pg_establish_connection);

    // Set recycling method based on configuration
    config.recycling_method = match conf.connection_recycling_method.to_lowercase().as_str() {
        "fast" => {
            info!("Using Fast connection recycling method (no validation query)");
            RecyclingMethod::Fast
        }
        "verified" => {
            info!("Using Verified connection recycling method (SELECT 1 validation query)");
            RecyclingMethod::Verified
        }
        _ => {
            error!(
                method = %conf.connection_recycling_method,
                "Invalid connection_recycling_method, defaulting to 'verified'. Valid options: 'fast', 'verified'"
            );
            RecyclingMethod::Verified
        }
    };

    let mgr = AsyncDieselConnectionManager::<AsyncPgConnection>::new_with_config(&conf.dsn, config);
    let pool = DeadpoolPool::builder(mgr)
        .max_size(conf.max_open_connections as usize)
        .build()?;
    set_async_db_pool(pool);

    Ok(())
}

// Source:
// https://github.com/weiznich/diesel_async/blob/main/examples/postgres/pooled-with-rustls/src/main.rs
fn pg_establish_connection(config: &str) -> BoxFuture<'_, ConnectionResult<AsyncPgConnection>> {
    let fut = async {
        let conf = config::get();

        let root_certs = get_root_certs(if conf.postgresql.ca_cert.is_empty() {
            None
        } else {
            Some(conf.postgresql.ca_cert.clone())
        })
        .map_err(|e| ConnectionError::BadConnection(e.to_string()))?;
        let rustls_config = rustls::ClientConfig::builder()
            .with_root_certificates(root_certs)
            .with_no_client_auth();
        let tls = tokio_postgres_rustls::MakeRustlsConnect::new(rustls_config);
        let (client, conn) = tokio_postgres::connect(config, tls)
            .await
            .map_err(|e| ConnectionError::BadConnection(e.to_string()))?;
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                error!(error = %e, "PostgreSQL connection error");
            }
        });
        AsyncPgConnection::try_from(client).await
    };
    fut.boxed()
}

fn get_async_db_pool() -> Result<AsyncPgPool> {
    let pool_r = ASYNC_PG_POOL.read().unwrap();
    let pool: AsyncPgPool = pool_r
        .as_ref()
        .ok_or_else(|| anyhow!("PostgreSQL connection pool is not initialized"))?
        .clone();
    Ok(pool)
}

pub async fn get_async_db_conn() -> Result<AsyncPgPoolConnection> {
    if let Ok(c) = WORK_CONNECTION.try_with(Clone::clone) {
        return Ok(AsyncPgPoolConnection::Work(c.lock_owned().await));
    }
    let pool = get_async_db_pool()?;

    let start = Instant::now();
    let res = pool.get().await?;

    STORAGE_PG_CONN_GET.observe(start.elapsed().as_secs_f64());

    Ok(AsyncPgPoolConnection::Pool(res))
}

fn set_async_db_pool(p: AsyncPgPool) {
    let mut pool_w = ASYNC_PG_POOL.write().unwrap();
    *pool_w = Some(p);
}
