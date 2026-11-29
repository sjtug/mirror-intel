use actix_web::body::{BodyStream, SizedStream};
use actix_web::http::header::{self, ContentType};
use actix_web::http::{StatusCode, Uri};
use actix_web::{HttpResponse, Responder};
use futures::stream::TryStreamExt;
use tracing::debug;
use url::Url;

use crate::common::Redirect;
use crate::common::{Config, IntelMission, IntelObject, IntelResponse, Task};
use crate::error::{Error, Result};

impl Task {
    /// Resolve a task.
    ///
    /// Returns cache if it is available, otherwise schedules a download and returns origin.
    async fn resolve_internal(
        self,
        mission: &IntelMission,
        config: &Config,
        head: bool,
    ) -> Result<IntelObject> {
        mission.metrics.resolve_counter.inc();
        let req = if head {
            mission.client.head(self.cached_url(config))
        } else {
            mission.client.get(self.cached_url(config))
        };
        match req.send().await {
            Ok(resp) if resp.status().is_success() => Ok(IntelObject::Cached { task: self, resp }),
            _ => {
                if mission.s3_health.is_healthy()
                    && let Some(tx) = &mission.tx
                {
                    mission.metrics.task_in_queue.inc();
                    // TODO this may block if the queue is full, which is not good
                    tx.clone()
                        .send(self.clone())
                        .await
                        .map_err(|_| Error::Send)?;
                }
                Ok(IntelObject::Origin { task: self })
            }
        }
    }

    /// Resolve a task.
    ///
    /// Returns cache if it is available, otherwise schedules a download and returns origin.
    ///
    /// # Content
    ///
    /// This method returns content of the cache if it is available.
    /// If you don't need it, consider using `resolve_no_content` instead.
    pub async fn resolve(self, mission: &IntelMission, config: &Config) -> Result<IntelObject> {
        self.resolve_internal(mission, config, false).await
    }

    /// Resolve a task.
    ///
    /// Returns cache if it is available, otherwise schedules a download and returns origin.
    ///
    /// # Content
    ///
    /// This method doesn't return content of the cache if it is available.
    /// If you need it, consider using `resolve` instead.
    pub async fn resolve_no_content(
        self,
        mission: &IntelMission,
        config: &Config,
    ) -> Result<IntelObject> {
        self.resolve_internal(mission, config, true).await
    }

    /// Always resolves to upstream. Neither returns cache nor schedules a download.
    pub const fn resolve_upstream(self) -> IntelObject {
        IntelObject::Origin { task: self }
    }
}

impl IntelObject {
    /// Extract original task from the object.
    pub const fn task(&self) -> &Task {
        match self {
            Self::Cached { task, .. } | Self::Origin { task, .. } => task,
        }
    }

    /// Get URL target.
    pub fn target_url(&self, config: &Config) -> Url {
        match self {
            Self::Cached { task, .. } => task.cached_url(config),
            Self::Origin { task } => task.upstream_url(),
        }
    }

    /// Respond with redirection.
    pub fn redirect(self, config: &Config) -> Redirect {
        match &self {
            Self::Cached { .. } => Redirect::Permanent(self.target_url(config).to_string()),
            Self::Origin { .. } => Redirect::Temporary(self.target_url(config).to_string()),
        }
    }

    /// Respond with rewritten upstream response.
    pub async fn rewrite_upstream(
        self,
        intel_mission: &IntelMission,
        below_size_kb: u64, // only responses with size below this will be rewritten
        f: impl Fn(String) -> String,
        config: &Config,
    ) -> Result<IntelResponse> {
        self.rewrite_upstream_with_accept(intel_mission, below_size_kb, None, f, config)
            .await
    }

    /// Respond with rewritten upstream response, optionally forwarding an `Accept` header.
    ///
    /// Supports both `Content-Length` and chunked responses up to `below_size_kb` KiB,
    /// and returns `404 Not Found` directly when upstream responds with `404`.
    pub async fn rewrite_upstream_with_accept(
        self,
        intel_mission: &IntelMission,
        below_size_kb: u64,
        accept: Option<&str>,
        f: impl Fn(String) -> String,
        config: &Config,
    ) -> Result<IntelResponse> {
        let task = self.task();
        let upstream = task.upstream_url();
        let mut req = intel_mission.client.get(upstream);
        if let Some(accept) = accept {
            req = req.header(header::ACCEPT.as_str(), accept);
        }
        let mut resp = req.send().await?;

        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(HttpResponse::NotFound().finish().into());
        }

        let max_bytes = below_size_kb.saturating_mul(1024);
        if resp.status().is_success() && resp.content_length().is_none_or(|len| len <= max_bytes) {
            let content_type = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_owned());

            let initial_cap = resp
                .content_length()
                .map(|len| len as usize)
                .unwrap_or(0)
                .min(max_bytes as usize);
            let mut body = Vec::with_capacity(initial_cap);
            let mut exceeded = false;
            while let Some(chunk) = resp.chunk().await? {
                if (body.len() as u64).saturating_add(chunk.len() as u64) > max_bytes {
                    exceeded = true;
                    break;
                }
                body.extend_from_slice(&chunk);
            }

            if !exceeded && let Ok(text) = String::from_utf8(body) {
                let text = f(text);
                return Ok(if let Some(content_type) = content_type {
                    HttpResponse::Ok()
                        .content_type(content_type.as_str())
                        .body(text)
                        .into()
                } else {
                    HttpResponse::Ok().body(text).into()
                });
            }
        }

        Ok(self.redirect(config).into())
    }

    /// Respond with reverse proxy.
    pub async fn reverse_proxy(self, intel_mission: &IntelMission) -> Result<HttpResponse> {
        let upstream_resp = match self {
            Self::Cached { resp, .. } => resp,
            Self::Origin { ref task } => {
                intel_mission.client.get(task.upstream_url()).send().await?
            }
        };

        let code = upstream_resp.status().normalize();
        let mut resp = HttpResponse::build(code);
        if let Some(content_type) = upstream_resp.headers().get("content-type")
            && let Ok(ct_str) = content_type.to_str()
        {
            resp.content_type(ct_str);
        }

        let content_length = upstream_resp.content_length();
        let stream = upstream_resp
            .bytes_stream()
            .map_err(futures::io::Error::other);

        Ok(if let Some(size) = content_length {
            resp.body(SizedStream::new(size, stream))
        } else {
            resp.body(BodyStream::new(stream))
        })
    }

    /// Respond with reverse proxy if it's a small cached file, or redirect otherwise.
    pub async fn stream_small_cached(
        self,
        size_kb: u64,
        intel_mission: &IntelMission,
        config: &Config,
    ) -> Result<IntelResponse> {
        match &self {
            Self::Cached { resp, .. } => {
                if let Some(content_length) = resp.content_length()
                    && content_length <= size_kb * 1024
                {
                    debug!("{} <= {}, direct stream", content_length, size_kb * 1024);
                    return Ok(self.reverse_proxy(intel_mission).await?.into());
                }
                Ok(self.redirect(config).into())
            }
            Self::Origin { .. } => Ok(self.redirect(config).into()),
        }
    }
}

/// 404 page.
pub async fn not_found(uri: Uri) -> impl Responder {
    no_route_for(&uri.to_string())
}

/// No route page.
///
/// Hint user to redirect to the S3 index page.
pub fn no_route_for(mut route: &str) -> HttpResponse {
    if route.ends_with('/') {
        route = &route[..route.len() - 1];
    }
    if route.starts_with('/') {
        route = &route[1..];
    }
    let body = format!(
        r#"<p>No route for {}.</p>
            <p>mirror-intel uses S3-like storage backend,
            which means that you could not browse files like other mirror
            sites. Please follow our instructions to set up your software
            registry. If you intend to browse, we have provided an experimental
            API to browse bucket.</p>
            <p><a href="/{}/?mirror_intel_list">Browse {}</a></p>"#,
        route, route, route
    );
    HttpResponse::Ok()
        .content_type(ContentType::html())
        .body(body)
}

trait StatusCodeExt {
    /// Deal with special case for NGINX 499.
    fn normalize(self) -> StatusCode;
}

impl StatusCodeExt for StatusCode {
    fn normalize(self) -> StatusCode {
        if self.as_u16() == 499 {
            Self::NOT_FOUND
        } else {
            self
        }
    }
}

impl StatusCodeExt for reqwest::StatusCode {
    fn normalize(self) -> StatusCode {
        let code = if self.as_u16() == 499 {
            404
        } else {
            self.as_u16()
        };
        StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;
    use std::time::Duration;

    use actix_http::body::to_bytes;
    use httpmock::{Method, MockServer};
    use reqwest::Client;
    use tokio::sync::mpsc::{Receiver, channel};

    use crate::common::{IntelObject, IntelResponse, S3Config, S3HealthStatus, Task};
    use crate::s3_cache::PrefetchCache;
    use crate::storage::get_anonymous_s3_client;
    use crate::{Config, IntelMission, Metrics, S3Health};

    async fn with_mock<F, Fut>(f: F)
    where
        F: FnOnce(MockServer, Arc<Config>, IntelMission, Receiver<Task>) -> Fut,
        Fut: Future<Output = ()>,
    {
        let server = MockServer::start_async().await;
        let config = Config {
            s3: S3Config {
                name: "test".to_string(),
                region: "test".to_string(),
                endpoint: "http://localhost:8081".to_string(),
                website_endpoint: server.base_url(),
                bucket: "bucket".to_string(),
                healthcheck_key_prefix: ".health".to_string(),
                healthcheck_interval_secs: 300,
                healthcheck_timeout_secs: 30,
            },
            ..Default::default()
        };
        let config = Arc::new(config);

        let (tx, rx) = channel(1024);
        let client = Client::new();

        let mission = IntelMission {
            tx: Some(tx),
            client,
            prefetch_client: Client::new(),
            metrics: Arc::new(Metrics::default()),
            s3_health: S3Health::healthy(),
            s3_client: Arc::new(get_anonymous_s3_client(&config.s3)),
            prefetch_cache: Arc::new(PrefetchCache::new(Duration::from_secs(60))),
        };

        f(server, config, mission, rx).await;
    }

    #[tokio::test]
    async fn must_resolve_cached() {
        with_mock(|server, config, mission, mut rx| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/bucket/storage/test"); // Matches a GET request.
                    then.status(200).body("test");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: "".to_string(),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let obj = task.resolve(&mission, &config).await.unwrap();
            match obj {
                IntelObject::Cached { resp, .. } => {
                    assert_eq!(resp.text().await.unwrap(), "test", "must retrieve content");
                }
                IntelObject::Origin { .. } => panic!("must be cached"),
            }
            assert!(rx.try_recv().is_err(), "must not schedule a download");
        })
        .await;
    }

    #[tokio::test]
    async fn must_resolve_cached_no_content() {
        with_mock(|server, config, mission, mut rx| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::HEAD).path("/bucket/storage/test"); // Matches a HEAD request.
                    then.status(200).body("test");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: "".to_string(),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let obj = task.resolve_no_content(&mission, &config).await.unwrap();
            match obj {
                IntelObject::Cached { resp, .. } => {
                    assert_eq!(resp.text().await.unwrap(), "", "must retrieve nothing");
                }
                IntelObject::Origin { .. } => panic!("must be cached"),
            }
            assert!(rx.try_recv().is_err(), "must not schedule a download");
        })
        .await;
    }

    #[tokio::test]
    async fn must_resolve_origin() {
        with_mock(|_server, config, mission, mut rx| async move {
            let task = Task {
                storage: "storage",
                origin: "".to_string(),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let obj = task.resolve(&mission, &config).await.unwrap();
            assert!(matches!(obj, IntelObject::Origin { .. }), "must be origin");
            assert!(rx.try_recv().is_ok(), "must schedule a download");
        })
        .await;
    }

    #[tokio::test]
    async fn must_not_schedule_origin_while_s3_is_degraded() {
        with_mock(|_server, config, mission, mut rx| async move {
            mission.s3_health.set(S3HealthStatus::Degraded);
            let task = Task {
                storage: "storage",
                origin: "".to_string(),
                path: "test".to_string(),
                retry_limit: 0,
            };

            let obj = task.resolve(&mission, &config).await.unwrap();

            assert!(matches!(obj, IntelObject::Origin { .. }), "must be origin");
            assert!(rx.try_recv().is_err(), "must not schedule a download");
        })
        .await;
    }

    #[tokio::test]
    async fn must_resolve_upstream() {
        with_mock(|server, _, _, mut rx| async move {
            let _mock_head = server
                .mock_async(|when, then| {
                    when.method(Method::HEAD).path("/bucket/storage/test");
                    then.status(200).body("test");
                })
                .await;
            let _mock_get = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/bucket/storage/test");
                    then.status(200).body("test");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: "".to_string(),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let obj = task.resolve_upstream();
            assert!(matches!(obj, IntelObject::Origin { .. }), "must be origin");
            assert!(rx.try_recv().is_err(), "must not schedule a download");
        })
        .await;
    }

    #[tokio::test]
    async fn must_rewrite_upstream() {
        with_mock(|server, config, mission, _| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/origin/test");
                    then.status(200).body("lorem ipsum");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: server.url("/origin"),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let obj = task
                .resolve_upstream()
                .rewrite_upstream(&mission, 1, |s| s.replace("ipsu", "lore"), &config)
                .await
                .unwrap();
            match obj {
                IntelResponse::Redirect(_) => panic!("must be response"),
                IntelResponse::Response(resp) => {
                    let body = to_bytes(resp.into_body()).await.unwrap();
                    let text = std::str::from_utf8(&body).unwrap();
                    assert_eq!(text, "lorem lorem", "must be rewritten");
                }
            }
        })
        .await;
    }

    #[tokio::test]
    async fn must_rewrite_upstream_respect_content_type() {
        with_mock(|server, config, mission, _| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/with_content_type");
                    then.status(200)
                        .header("content-type", "text/plain")
                        .body("lorem ipsum");
                })
                .await;
            let _mock2 = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/without_content_type");
                    then.status(200).body("lorem ipsum");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: server.base_url(),
                path: "with_content_type".to_string(),
                retry_limit: 0,
            };
            let obj = task
                .resolve_upstream()
                .rewrite_upstream(&mission, 1, |s| s, &config)
                .await
                .unwrap();
            match obj {
                IntelResponse::Redirect(_) => panic!("must be response"),
                IntelResponse::Response(resp) => {
                    assert_eq!(
                        resp.headers()
                            .get("content-type")
                            .unwrap()
                            .to_str()
                            .unwrap(),
                        "text/plain",
                        "must be text/plain"
                    );
                }
            }
            let task2 = Task {
                storage: "storage",
                origin: server.base_url(),
                path: "without_content_type".to_string(),
                retry_limit: 0,
            };
            let obj2 = task2
                .resolve_upstream()
                .rewrite_upstream(&mission, 1, |s| s, &config)
                .await
                .unwrap();
            match obj2 {
                IntelResponse::Redirect(_) => panic!("must be response"),
                IntelResponse::Response(resp) => {
                    assert!(resp.headers().get("content-type").is_none(), "must be none");
                }
            }
        })
        .await;
    }

    #[tokio::test]
    async fn must_not_rewrite_upstream_oversize() {
        with_mock(|server, config, mission, _| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/origin/test");
                    then.status(200).body([0; 1025]);
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: server.url("/origin"),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let obj = task
                .resolve_upstream()
                .rewrite_upstream(&mission, 1, |s| s, &config)
                .await
                .unwrap();
            assert!(
                matches!(obj, IntelResponse::Redirect(_)),
                "must be redirect"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn must_rewrite_upstream_with_accept_and_404() {
        with_mock(|server, config, mission, _| async move {
            let _mock_json = server
                .mock_async(|when, then| {
                    when.method(Method::GET)
                        .path("/simple/requests/")
                        .header("accept", "application/vnd.pypi.simple.v1+json");
                    then.status(200)
                        .header("content-type", "application/vnd.pypi.simple.v1+json")
                        .body(r#"{"url":"https://files.pythonhosted.org/packages/a/b.whl"}"#);
                })
                .await;
            let _mock_404 = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/simple/missing/");
                    then.status(404);
                })
                .await;

            let task = Task {
                storage: "pypi",
                origin: server.url("/simple"),
                path: "requests/".to_string(),
                retry_limit: 0,
            };
            let obj = task
                .resolve_upstream()
                .rewrite_upstream_with_accept(
                    &mission,
                    16,
                    Some("application/vnd.pypi.simple.v1+json"),
                    |s| {
                        s.replace(
                            "https://files.pythonhosted.org/packages",
                            "https://mirror.example/pypi-packages",
                        )
                    },
                    &config,
                )
                .await
                .unwrap();
            match obj {
                IntelResponse::Redirect(_) => panic!("must be response"),
                IntelResponse::Response(resp) => {
                    assert_eq!(resp.status(), super::StatusCode::OK);
                    assert_eq!(
                        resp.headers()
                            .get("content-type")
                            .unwrap()
                            .to_str()
                            .unwrap(),
                        "application/vnd.pypi.simple.v1+json"
                    );
                    let body = to_bytes(resp.into_body()).await.unwrap();
                    assert_eq!(
                        std::str::from_utf8(&body).unwrap(),
                        r#"{"url":"https://mirror.example/pypi-packages/a/b.whl"}"#
                    );
                }
            }

            let missing_task = Task {
                storage: "pypi",
                origin: server.url("/simple"),
                path: "missing/".to_string(),
                retry_limit: 0,
            };
            let missing_obj = missing_task
                .resolve_upstream()
                .rewrite_upstream_with_accept(&mission, 16, None, |s| s, &config)
                .await
                .unwrap();
            match missing_obj {
                IntelResponse::Redirect(_) => panic!("404 must not redirect"),
                IntelResponse::Response(resp) => {
                    assert_eq!(resp.status(), super::StatusCode::NOT_FOUND);
                }
            }
        })
        .await;
    }

    #[tokio::test]
    async fn must_reverse_proxy_origin() {
        with_mock(|server, _, mission, _| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/origin/test");
                    then.status(200)
                        .header("content-type", "text/plain")
                        .body(b"test");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: server.url("/origin"),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let resp = task
                .resolve_upstream()
                .reverse_proxy(&mission)
                .await
                .unwrap();
            assert_eq!(
                resp.headers()
                    .get("content-type")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "text/plain",
                "must forward content-type"
            );
            let body = to_bytes(resp.into_body()).await.unwrap();
            assert_eq!(&*body, b"test", "must be test");
        })
        .await;
    }

    #[tokio::test]
    async fn must_reverse_proxy_cache() {
        with_mock(|server, config, mission, _| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/bucket/storage/test");
                    then.status(200)
                        .header("content-type", "text/plain")
                        .body("cached");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: server.url("/origin"),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let resp = task
                .resolve(&mission, &config)
                .await
                .unwrap()
                .reverse_proxy(&mission)
                .await
                .unwrap();
            assert_eq!(
                resp.headers()
                    .get("content-type")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "text/plain",
                "must forward content-type"
            );
            let body = to_bytes(resp.into_body()).await.unwrap();
            assert_eq!(&*body, b"cached", "must be cached");
        })
        .await;
    }

    #[tokio::test]
    async fn must_stream_small_cached() {
        with_mock(|server, config, mission, _| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/bucket/storage/test");
                    then.status(200).body("cached");
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: server.url("/origin"),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let resp = task
                .resolve(&mission, &config)
                .await
                .unwrap()
                .stream_small_cached(1, &mission, &config)
                .await
                .unwrap();
            assert!(
                matches!(resp, IntelResponse::Response(_)),
                "must be response"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn must_not_stream_small_cached_oversize() {
        with_mock(|server, config, mission, _| async move {
            let _mock = server
                .mock_async(|when, then| {
                    when.method(Method::GET).path("/bucket/storage/test");
                    then.status(200).body([0; 1025]);
                })
                .await;
            let task = Task {
                storage: "storage",
                origin: server.url("/origin"),
                path: "test".to_string(),
                retry_limit: 0,
            };
            let resp = task
                .resolve(&mission, &config)
                .await
                .unwrap()
                .stream_small_cached(1, &mission, &config)
                .await
                .unwrap();
            assert!(
                matches!(resp, IntelResponse::Redirect(_)),
                "must be redirected"
            );
        })
        .await;
    }
}
