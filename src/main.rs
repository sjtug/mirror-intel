use std::sync::Arc;
use std::time::Duration;

use actix_web::{App, HttpServer, guard, web};
use prometheus::{Encoder, TextEncoder};
use tokio::sync::mpsc::channel;
use tracing::{info, warn};
use tracing_actix_web::TracingLogger;
use tracing_bunyan_formatter::{BunyanFormattingLayer, JsonStorageLayer};
use tracing_log::LogTracer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::{EnvFilter, Registry, fmt};

use artifacts::download_artifacts;
use browse::list;
use cache_metrics::monitor_cache_size;
use common::{Config, IntelMission, Metrics, S3Health};
use error::{Error, Result};
use queue::queue_length;
use repos::{configure_repo_routes, index};
use s3_cache::{PrefetchCache, default_head_prefetch_ttl};
use storage::{get_s3_client, initialize_s3_health, mark_s3_degraded, monitor_s3_health};
use utils::not_found;

use reqwest::{Client, ClientBuilder};

mod artifacts;
mod browse;
mod cache_metrics;
mod common;
mod error;
mod flutter;
mod intel_path;
mod omniflake;
mod pypi_index;
mod queue;
mod repos;
mod s3_cache;
mod storage;
mod utils;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Create a logger with styled output, env-filter, and async logging.
fn setup_log() -> impl Drop {
    let registry = Registry::default().with(EnvFilter::from_default_env());
    let (writer, guard) = tracing_appender::non_blocking(std::io::stdout());

    let rust_log_format = std::env::var("RUST_LOG_FORMAT")
        .unwrap_or_default()
        .to_lowercase();

    let use_json = match rust_log_format.as_str() {
        "plain" => false,
        "json" => true,
        "" => !cfg!(debug_assertions),
        format => {
            let dev = cfg!(debug_assertions);
            warn!(
                "RUST_LOG_FORMAT is set to '{}', but mirror-intel is in {} mode. Using '{}'",
                format,
                if dev { "debug" } else { "release" },
                if dev { "plain" } else { "json" }
            );
            !dev
        }
    };

    if use_json {
        tracing::subscriber::set_global_default(registry.with(JsonStorageLayer).with(
            BunyanFormattingLayer::new("mirror-intel".to_string(), writer),
        ))
        .expect("Unable to set logger");
    } else {
        tracing::subscriber::set_global_default(
            registry.with(fmt::Layer::default().pretty().with_writer(writer)),
        )
        .expect("Unable to set logger");
    };

    guard
}

/// Metrics endpoint.
pub async fn metrics_endpoint(intel_mission: web::Data<IntelMission>) -> Result<Vec<u8>> {
    let mut buffer = vec![];
    let encoder = TextEncoder::new();
    let metric_families = intel_mission.metrics.gather();
    encoder
        .encode(&metric_families, &mut buffer)
        .map_err(|err| Error::Custom(format!("failed to encode metrics: {:?}", err)))?;
    Ok(buffer)
}

#[tokio::main]
async fn main() {
    LogTracer::init().unwrap();
    let _guard = setup_log();

    let config: Arc<Config> = Arc::new(common::collect_config());

    info!(?config, "config loaded");

    let metrics = Arc::new(Metrics::default());
    tokio::spawn(monitor_cache_size(
        config.buffer_path.clone(),
        Duration::from_secs(config.cache_size_scan_interval_secs.max(1)),
        metrics.clone(),
    ));
    let s3_health = S3Health::default();
    let s3_upload_client = if config.read_only {
        None
    } else {
        match get_s3_client(&config.s3) {
            Ok(client) => {
                info!("checking authenticated S3 PutObject health...");
                initialize_s3_health(&client, &config.s3, &s3_health, &metrics).await;
                tokio::spawn(monitor_s3_health(
                    client.clone(),
                    config.s3.clone(),
                    s3_health.clone(),
                    metrics.clone(),
                ));
                Some(client)
            }
            Err(error) => {
                mark_s3_degraded(&s3_health, &metrics, &error);
                None
            }
        }
    };

    info!("starting server...");

    let metrics_download = metrics.clone();
    let s3_health_download = s3_health.clone();
    let tx = s3_upload_client.map(|s3_client| {
        // NOTE: The global bounded channel (`max_pending_task` capacity) can deadlock
        // under heavy load from many large-file requests. See issue #24.
        let (tx, rx) = channel(config.max_pending_task);

        let config_download = config.clone();

        // Spawn caching future.
        tokio::spawn(async move {
            download_artifacts(
                rx,
                Client::new(),
                config_download,
                metrics_download,
                s3_health_download,
                s3_client,
            )
            .await;
        });

        tx
    });

    let client = ClientBuilder::new()
        .user_agent(&config.user_agent)
        .build()
        .unwrap();
    let prefetch_client = ClientBuilder::new()
        .user_agent(&config.user_agent)
        .build()
        .unwrap();
    let head_prefetch_ttl = match config.head_prefetch_cache_ttl_secs {
        Some(0) => {
            warn!("head_prefetch_cache_ttl_secs must be greater than 0; using default");
            default_head_prefetch_ttl()
        }
        Some(ttl) => std::time::Duration::from_secs(ttl),
        None => default_head_prefetch_ttl(),
    };
    let prefetch_cache = Arc::new(PrefetchCache::new(head_prefetch_ttl));

    let mission = IntelMission {
        tx,
        client,
        prefetch_client,
        metrics,
        s3_health,
        s3_client: Arc::new(storage::get_anonymous_s3_client(&config.s3)),
        prefetch_cache,
    };

    let addr = config.address.clone();
    let port = config.port;
    let workers = config.workers;

    let mut server = HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(mission.clone()))
            .app_data(web::Data::from(config.clone()))
            .route("/metrics", web::get().to(metrics_endpoint))
            .route(
                "/{path:.*}",
                web::get()
                    .guard(guard::fn_guard(|ctx| {
                        ctx.head().uri.query() == Some("mirror_intel_list")
                    }))
                    .to(list),
            )
            .configure(configure_repo_routes)
            .route(
                "/{path:.*}",
                web::route()
                    .guard(guard::Any(guard::Get()).or(guard::Head()))
                    .to(index),
            )
            .default_service(web::route().to(not_found))
            .wrap_fn(queue_length)
            .wrap(TracingLogger::default())
    });

    if let Some(workers) = workers {
        server = server.workers(workers);
    }

    server.bind((&*addr, port)).unwrap().run().await.unwrap();
}
