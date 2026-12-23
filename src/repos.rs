use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use actix_web::body::SizedStream;
use actix_web::http::{Method, StatusCode, Uri, header};
use actix_web::{HttpRequest, HttpResponse, Route, Scope, guard, web};
use bytes::Bytes;
use percent_encoding::percent_decode_str;
use regex::Regex;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::error::Result;
use crate::intel_path::IntelPath;
use crate::omniflake;
use crate::pypi_index;
use crate::{
    Error,
    common::{Config, Endpoints, IntelMission, IntelResponse, Redirect, Task},
    s3_cache::{PreCacheStatus, S3OnlyProbe},
    utils,
};

// NOTE: modify this to use alternative base URL to query wheel metadata
const PYPI_PACKAGES_METADATA_ORIGIN: &str = "https://files.pythonhosted.org/packages";

/// Routing decision returned by a `classify` closure in [`simple_intel`].
pub enum RouteAction {
    /// Return 404 without consulting S3 or upstream.
    NotFound,
    /// Reverse-proxy GET from upstream and return an empty 200 response to HEAD.
    Proxy,
    /// Follow the smart-cache strategy (redirect HEAD, stream or cache GET).
    /// NOTE: Due to S3 API restriction, this is often paired with a
    /// prefetch cache to fix response code inconsistency.
    Cache,
    /// Permanently redirect (301) to the upstream URL.
    Redirect,
}

pub(crate) struct SimpleRequest {
    pub route: &'static str,
    pub origin: String,
    pub path: String,
    pub action: RouteAction,
    pub method: Method,
    pub uri: Uri,
}

pub(crate) async fn simple_intel_response(
    request: SimpleRequest,
    intel_mission: web::Data<IntelMission>,
    config: web::Data<Config>,
) -> Result<IntelResponse> {
    let task = Task {
        storage: request.route,
        retry_limit: config.max_retries,
        origin: request.origin,
        path: request.path,
    };

    // Rejected paths stay rejected even when a query string is present.
    if matches!(&request.action, RouteAction::NotFound) {
        return Ok(HttpResponse::NotFound().finish().into());
    }

    // Redirect (307) to upstream if any query param exists.
    // NOTE: use 302 instead of 307
    if let Some(query) = request.uri.query() {
        return Ok(Redirect::Temporary(format!("{}?{}", task.upstream_url(), query)).into());
    }

    match request.action {
        RouteAction::NotFound => unreachable!("handled before query-string redirect"),
        // Preserve legacy find-links behavior: GET proxies the upstream HTML while
        // HEAD reports availability without contacting upstream.
        RouteAction::Proxy => {
            let resp = if request.method == Method::HEAD {
                HttpResponse::Ok().finish().into()
            } else {
                task.resolve_upstream()
                    .reverse_proxy(&intel_mission)
                    .await?
                    .into()
            };
            Ok(resp)
        }
        // Smart-cache: consults the prefetch cache first. If no entry exists,
        // returns 404. HEAD requests redirect to origin; GET requests either stream
        // small cached objects directly or redirect for larger ones.
        RouteAction::Cache => {
            if matches!(
                intel_mission
                    .prefetch_cache
                    .prefetch_cache_action(&task, &intel_mission, &config)
                    .await,
                PreCacheStatus::None
            ) {
                return Ok(HttpResponse::NotFound().finish().into());
            }

            let resp = if request.method == Method::HEAD {
                task.resolve_no_content(&intel_mission, &config)
                    .await?
                    .redirect(&config)
                    .into()
            } else {
                task.resolve(&intel_mission, &config)
                    .await?
                    .stream_small_cached(config.direct_stream_size_kb, &intel_mission, &config)
                    .await?
            };
            Ok(resp)
        }
        // Permanent redirect (301) to the upstream URL.
        RouteAction::Redirect => Ok(Redirect::Permanent(task.upstream_url().to_string()).into()),
    }
}

pub fn simple_intel(
    origin_injection: impl Fn(&Endpoints) -> &str + Clone + Send + Sync + 'static,
    route: &'static str,
    classify: impl Fn(&Config, &str) -> RouteAction + Clone + Send + 'static,
) -> Route {
    simple_intel_with_path_origin(
        move |endpoints, _path| origin_injection(endpoints).to_string(),
        route,
        classify,
    )
}

fn simple_intel_with_path_origin(
    origin_injection: impl Fn(&Endpoints, &str) -> String + Clone + Send + Sync + 'static,
    route: &'static str,
    classify: impl Fn(&Config, &str) -> RouteAction + Clone + Send + 'static,
) -> Route {
    let handler = move |path: IntelPath,
                        method: Method,
                        uri: Uri,
                        intel_mission: web::Data<IntelMission>,
                        config: web::Data<Config>| {
        let origin_injection = origin_injection.clone();
        let classify = classify.clone();
        async move {
            let path = path.to_string();
            let origin = origin_injection(&config.endpoints, &path);
            let action = classify(&config, &path);
            simple_intel_response(
                SimpleRequest {
                    route,
                    origin,
                    path,
                    action,
                    method,
                    uri,
                },
                intel_mission,
                config,
            )
            .await
        }
    };
    // Route with handler for GET and HEAD methods, otherwise 404
    web::route()
        .guard(guard::Any(guard::Get()).or(guard::Head()))
        .to(handler)
}

fn pypi_packages_origin(endpoints: &Endpoints, path: &str) -> String {
    if path.ends_with(".metadata") {
        PYPI_PACKAGES_METADATA_ORIGIN.to_string()
    } else {
        endpoints.pypi_packages.clone()
    }
}

/// Classify every path as [`RouteAction::Cache`].
///
/// Use as the `classify` argument for routes where all requests follow the
/// smart-cache strategy.
pub fn classify_cache_all(_config: &Config, _path: &str) -> RouteAction {
    RouteAction::Cache
}

/// Convert a boolean filter into a `classify` closure.
///
/// Paths that pass the filter get [`RouteAction::Cache`];
/// all others get [`RouteAction::Redirect`].
pub fn classify_with(
    filter: impl Fn(&Config, &str) -> bool + Clone + Send + 'static,
) -> impl Fn(&Config, &str) -> RouteAction + Clone + Send + 'static {
    move |config: &Config, path: &str| match filter(config, path) {
        true => RouteAction::Cache,
        false => RouteAction::Redirect,
    }
}

/// Classify paths for the pytorch-wheels route.
///
/// * Exact legacy `torch_stable.html` find-links page → [`RouteAction::Proxy`].
/// * Other legacy `.html` find-links pages → [`RouteAction::NotFound`].
/// * Source archives (`.tar.gz`, `.zip`, `.exe`) → [`RouteAction::Redirect`].
/// * Wheel artifacts and other non-index paths → [`RouteAction::Cache`].
///
/// Generated trailing-slash Simple Repository indexes are handled by the more
/// specific routes registered before this classifier.
pub fn wheels_route_classify(_config: &Config, path: &str) -> RouteAction {
    if path == "torch_stable.html" {
        return RouteAction::Proxy;
    }
    if path.ends_with(".html") {
        return RouteAction::NotFound;
    }

    // Source archives and Windows installers — redirect to upstream.
    if path.ends_with(".tar.gz") || path.ends_with(".zip") || path.ends_with(".exe") {
        return RouteAction::Redirect;
    }

    RouteAction::Cache
}

/// Mount a generated Simple Repository index and its on-demand artifacts.
///
/// Index documents are authoritative in `index_storage`; artifact requests use
/// the existing smart-cache classifier and may come from a different S3 prefix.
pub fn pypi_index_scope(
    public_route: &'static str,
    index_storage: &'static str,
    artifact_storage: &'static str,
    origin_injection: impl Fn(&Endpoints) -> &str + Clone + Send + Sync + 'static,
    classify: impl Fn(&Config, &str) -> RouteAction + Clone + Send + 'static,
) -> Scope {
    let root_handler = move |request: HttpRequest,
                             intel_mission: web::Data<IntelMission>,
                             config: web::Data<Config>| async move {
        if !request.path().ends_with('/') {
            let mut location = format!("/{public_route}/");
            if let Some(query) = request.uri().query() {
                location.push('?');
                location.push_str(query);
            }
            return Ok::<_, Error>(
                HttpResponse::MovedPermanently()
                    .insert_header(("Location", location))
                    .finish()
                    .into(),
            );
        }
        pypi_index::serve(
            index_storage,
            public_route,
            "",
            &request,
            intel_mission,
            config,
        )
        .await
    };
    let nested_handler = move |path: IntelPath,
                               request: HttpRequest,
                               intel_mission: web::Data<IntelMission>,
                               config: web::Data<Config>| async move {
        pypi_index::serve(
            index_storage,
            public_route,
            &path,
            &request,
            intel_mission,
            config,
        )
        .await
    };
    let slashless_origin = origin_injection.clone();
    let slashless_classify = classify.clone();
    let slashless_handler = move |path: IntelPath,
                                  method: Method,
                                  uri: Uri,
                                  intel_mission: web::Data<IntelMission>,
                                  config: web::Data<Config>| {
        let origin_injection = slashless_origin.clone();
        let classify = slashless_classify.clone();
        async move {
            let path = path.to_string();
            if let Some(canonical) =
                pypi_index::canonical_index_path(index_storage, &path, &intel_mission, &config)
                    .await?
            {
                let mut location = format!("/{public_route}/{canonical}/");
                if let Some(query) = uri.query() {
                    location.push('?');
                    location.push_str(query);
                }
                return Ok::<_, Error>(
                    HttpResponse::MovedPermanently()
                        .insert_header(("Location", location))
                        .finish()
                        .into(),
                );
            }

            let origin = origin_injection(&config.endpoints).to_string();
            let action = classify(&config, &path);
            simple_intel_response(
                SimpleRequest {
                    route: artifact_storage,
                    origin,
                    path,
                    action,
                    method,
                    uri,
                },
                intel_mission,
                config,
            )
            .await
        }
    };

    web::scope(&format!("/{public_route}"))
        .route(
            "",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(root_handler),
        )
        .route(
            "/",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(root_handler),
        )
        .route(
            "/{path:.+}/",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(nested_handler),
        )
        .route(
            "/{path:(?:[^/]+/)*[^/.]+}",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(slashless_handler),
        )
        .route(
            "/{path:.+}",
            simple_intel(origin_injection, artifact_storage, classify),
        )
}

pub fn ostree_allow(_config: &Config, path: &str) -> bool {
    !(path.starts_with("summary") || path.starts_with("config") || path.starts_with("refs/"))
}

pub fn rust_static_allow(_config: &Config, path: &str) -> bool {
    // ignore all folder other than `rustup`.
    if !path.starts_with("dist") && !path.starts_with("rustup") {
        return false;
    }

    // ignore `toml` under `rustup` folder
    if path.starts_with("rustup") && path.ends_with(".toml") {
        return false;
    }

    true
}

pub fn github_release_allow(config: &Config, path: &str) -> bool {
    static REGEX: LazyLock<Regex> =
        LazyLock::new(|| Regex::new("^[^/]+/[^/]+/releases/download/[^/]+/[^/]+$").unwrap());

    if !config
        .github_release
        .allow
        .iter()
        .any(|repo| path.starts_with(repo))
    {
        return false;
    }

    REGEX.is_match(path)
}

pub fn sjtug_internal_allow(_config: &Config, path: &str) -> bool {
    static REGEX: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new("^[^/]*/releases/download/[^/]*/[^/]*[.](tar[.]gz|zip)$").unwrap()
    });

    REGEX.is_match(path)
}

pub fn flutter_allow(_config: &Config, path: &str) -> bool {
    if path.starts_with("releases/") {
        return !path.ends_with(".json");
    }

    if path.starts_with("flutter/") {
        if path.ends_with("lcov.info") {
            return false;
        }
        return true;
    }

    if path.starts_with("android/") {
        return true;
    }

    if path.starts_with("gradle-wrapper/") {
        return true;
    }

    if path.starts_with("ios-usb-dependencies/") {
        return true;
    }

    if path.starts_with("mingit/") {
        return true;
    }

    false
}

pub fn linuxbrew_allow(_config: &Config, path: &str) -> bool {
    path.contains(".x86_64_linux")
}

pub fn gradle_allow(_config: &Config, path: &str) -> bool {
    path.ends_with(".zip")
}

pub fn configure_repo_routes(config: &mut web::ServiceConfig) {
    config
        .route(
            "/crates.io/{path:.+}",
            simple_intel(|c| &c.crates_io, "crates.io", classify_cache_all),
        )
        .route(
            "/flathub/{path:.+}",
            simple_intel(|c| &c.flathub, "flathub", classify_with(ostree_allow)),
        )
        .route(
            "/fedora-ostree/{path:.+}",
            simple_intel(
                |c| &c.fedora_ostree,
                "fedora-ostree",
                classify_with(ostree_allow),
            ),
        )
        .route(
            "/fedora-iot/{path:.+}",
            simple_intel(|c| &c.fedora_iot, "fedora-iot", classify_with(ostree_allow)),
        )
        .route(
            "/pypi-packages/{path:.+}",
            simple_intel_with_path_origin(
                pypi_packages_origin,
                "pypi-packages",
                classify_cache_all,
            ),
        )
        .route(
            "/homebrew-bottles/{path:.+}",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(homebrew_bottles),
        )
        .route(
            "/linuxbrew-bottles/{path:.+}",
            simple_intel(
                |c| &c.linuxbrew_bottles,
                "linuxbrew-bottles",
                classify_with(linuxbrew_allow),
            ),
        )
        .route(
            "/rust-static/{path:.+}",
            simple_intel(
                |c| &c.rust_static,
                "rust-static",
                classify_with(rust_static_allow),
            ),
        )
        .service(pypi_index_scope(
            "pytorch-wheels",
            "pytorch-wheels/simple",
            "pytorch-wheels",
            |c| &c.pytorch_wheels,
            wheels_route_classify,
        ))
        .service(pypi_index_scope(
            "astral-wheels",
            "astral-wheels/simple",
            "astral-wheels",
            |c| &c.astral_wheels,
            classify_cache_all,
        ))
        .route(
            "/sjtug-internal/{path:.+}",
            simple_intel(
                |c| &c.sjtug_internal,
                "sjtug-internal",
                classify_with(sjtug_internal_allow),
            ),
        )
        .route(
            "/flutter_infra/{path:.+}",
            simple_intel(
                |c| &c.flutter_infra,
                "flutter_infra",
                classify_with(flutter_allow),
            ),
        )
        .route(
            "/flutter_infra_release/{path:.+}",
            simple_intel(
                |c| &c.flutter_infra_release,
                "flutter_infra_release",
                classify_with(flutter_allow),
            ),
        )
        .route(
            "/github-release/{path:.+}",
            simple_intel(
                |c| &c.github_release,
                "github-release",
                classify_with(github_release_allow),
            ),
        )
        .route(
            "/opam-cache/{path:.+}",
            simple_intel(|c| &c.opam_cache, "opam-cache", classify_cache_all),
        )
        .route(
            "/gradle/distributions/{path:.+}",
            simple_intel(
                |c| &c.gradle_distribution,
                "gradle/distributions",
                classify_with(gradle_allow),
            ),
        )
        .route(
            "/dart-pub/",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(dart_pub_root),
        )
        .route(
            "/dart-pub/{path:.+}",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(dart_pub),
        )
        .route(
            "/pypi/web/simple/{path:.+}",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(pypi),
        )
        .route("/guix/{path:.+}", nix_intel(|c| &c.guix, "guix"))
        .route(
            "/guix-bordeaux/{path:.+}",
            nix_intel(|c| &c.guix_bordeaux, "guix-bordeaux"),
        )
        .route(
            "/nix-channels/store/{path:.+}",
            nix_intel(|c| &c.nix_channels_store, "nix-channels/store"),
        );
    omniflake::configure_routes(config);
}

const LOCAL_FILE_STREAM_CHUNK_SIZE: usize = 64 * 1024;

fn is_valid_dart_package_name(pkg: &str) -> bool {
    !pkg.is_empty() && pkg.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn is_safe_path_segment(seg: &str) -> bool {
    !seg.is_empty()
        && !seg.starts_with('.')
        && !seg.contains('/')
        && !seg.contains('\\')
        && !seg.contains('\0')
        && !seg.contains("..")
}

/// Map `api/archives/{pkg}-{version}.tar.gz` (with percent-decoding for e.g. `%2B` -> `+`)
/// to `{local_root}/packages/{pkg}/versions/{version}.tar.gz`.
fn resolve_dart_pub_archive_path(local_root: &Path, task_path: &str) -> Option<PathBuf> {
    let raw_filename = task_path.strip_prefix("api/archives/")?;
    if raw_filename.is_empty() || raw_filename.contains('/') {
        return None;
    }
    let decoded = percent_decode_str(raw_filename).decode_utf8().ok()?;
    let stem = decoded.strip_suffix(".tar.gz")?;
    let (pkg, version) = stem.split_once('-')?;
    if !is_valid_dart_package_name(pkg) || !is_safe_path_segment(version) {
        return None;
    }
    Some(
        local_root
            .join("packages")
            .join(pkg)
            .join("versions")
            .join(format!("{version}.tar.gz")),
    )
}

/// Map `packages/{...}` (with per-segment percent-decoding and traversal checks)
/// to `{local_root}/packages/{...}`.
fn resolve_dart_pub_packages_path(local_root: &Path, task_path: &str) -> Option<PathBuf> {
    let rest = task_path.strip_prefix("packages/")?;
    if rest.is_empty() {
        return None;
    }
    let mut path = local_root.join("packages");
    let mut segment_count = 0usize;
    for raw_seg in rest.split('/') {
        if raw_seg.is_empty() {
            return None;
        }
        let decoded = percent_decode_str(raw_seg).decode_utf8().ok()?;
        if !is_safe_path_segment(&decoded) {
            return None;
        }
        path.push(decoded.as_ref());
        segment_count += 1;
    }
    if segment_count == 0 { None } else { Some(path) }
}

/// Parse a single HTTP `Range: bytes=...` header into an inclusive `(start, end)` range.
///
/// Returns `None` when the header is absent/unsupported/multi-range (caller serves full `200 OK`),
/// `Some(Err(()))` when the range is unsatisfiable (`416`), or `Some(Ok((start, end)))` (`206`).
fn parse_single_byte_range(
    header_value: &str,
    total_len: u64,
) -> Option<std::result::Result<(u64, u64), ()>> {
    let spec = header_value.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (start_str, end_str) = spec.split_once('-')?;
    let start_str = start_str.trim();
    let end_str = end_str.trim();

    if total_len == 0 {
        return Some(Err(()));
    }

    if start_str.is_empty() {
        let suffix: u64 = end_str.parse().ok()?;
        if suffix == 0 {
            return Some(Err(()));
        }
        let start = total_len.saturating_sub(suffix);
        return Some(Ok((start, total_len - 1)));
    }

    let start: u64 = start_str.parse().ok()?;
    if start >= total_len {
        return Some(Err(()));
    }
    let end = if end_str.is_empty() {
        total_len - 1
    } else {
        let parsed: u64 = end_str.parse().ok()?;
        if parsed < start {
            return Some(Err(()));
        }
        parsed.min(total_len - 1)
    };
    Some(Ok((start, end)))
}

pub(crate) async fn serve_local_file(path: &Path, req: &HttpRequest) -> Option<HttpResponse> {
    let mut file = tokio::fs::File::open(path).await.ok()?;
    let metadata = file.metadata().await.ok()?;
    if !metadata.is_file() {
        return None;
    }

    let total_len = metadata.len();
    let last_modified = metadata.modified().ok().map(header::HttpDate::from);
    let content_type = if path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.ends_with(".tar.gz") || n.ends_with(".tgz"))
    {
        "application/gzip"
    } else {
        "application/octet-stream"
    };

    let range = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| parse_single_byte_range(s, total_len));

    let (status, start, len, content_range) = match range {
        Some(Err(())) => {
            return Some(
                HttpResponse::RangeNotSatisfiable()
                    .insert_header((header::CONTENT_RANGE, format!("bytes */{total_len}")))
                    .finish(),
            );
        }
        Some(Ok((start, end))) => (
            StatusCode::PARTIAL_CONTENT,
            start,
            end - start + 1,
            Some(format!("bytes {start}-{end}/{total_len}")),
        ),
        None => (StatusCode::OK, 0, total_len, None),
    };

    let mut builder = HttpResponse::build(status);
    builder
        .content_type(content_type)
        .insert_header((header::ACCEPT_RANGES, "bytes"));
    if let Some(lm) = last_modified {
        builder.insert_header((header::LAST_MODIFIED, lm));
    }
    if let Some(cr) = content_range {
        builder.insert_header((header::CONTENT_RANGE, cr));
    }

    if req.method() == Method::HEAD {
        return Some(builder.body(SizedStream::new(
            len,
            futures::stream::empty::<std::io::Result<Bytes>>(),
        )));
    }

    if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
        return None;
    }

    let stream = futures::stream::unfold((file, len), |(mut file, remaining)| async move {
        if remaining == 0 {
            return None;
        }
        let to_read = remaining.min(LOCAL_FILE_STREAM_CHUNK_SIZE as u64) as usize;
        let mut buf = vec![0u8; to_read];
        match file.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((
                    Ok::<Bytes, std::io::Error>(Bytes::from(buf)),
                    (file, remaining - n as u64),
                ))
            }
            Err(err) => Some((Err(err), (file, 0))),
        }
    });

    Some(builder.body(SizedStream::new(len, stream)))
}

pub async fn dart_pub_root(config: web::Data<Config>) -> IntelResponse {
    Redirect::Temporary(config.endpoints.dart_pub.clone()).into()
}

pub async fn dart_pub(
    req: HttpRequest,
    path: IntelPath,
    uri: Uri,
    intel_mission: web::Data<IntelMission>,
    config: web::Data<Config>,
) -> Result<IntelResponse> {
    let origin = config.endpoints.dart_pub.trim_end_matches('/').to_string();
    let path = path.to_string();
    let task = Task {
        storage: "dart-pub",
        retry_limit: config.max_retries,
        origin: origin.clone(),
        path,
    };

    let upstream_with_query = || match uri.query() {
        Some(query) => format!("{}?{}", task.upstream_url(), query),
        None => task.upstream_url().to_string(),
    };

    if let Some(local_root) = &config.endpoints.dart_pub_local_path {
        if task.path.starts_with("api/archives/") {
            if uri.query().is_none()
                && let Some(local_path) = resolve_dart_pub_archive_path(local_root, &task.path)
                && let Some(resp) = serve_local_file(&local_path, &req).await
            {
                return Ok(resp.into());
            }
            return Ok(Redirect::Temporary(upstream_with_query()).into());
        }

        if task.path.starts_with("packages/") {
            if uri.query().is_none()
                && let Some(local_path) = resolve_dart_pub_packages_path(local_root, &task.path)
                && let Some(resp) = serve_local_file(&local_path, &req).await
            {
                return Ok(resp.into());
            }
            return Ok(Redirect::Temporary(upstream_with_query()).into());
        }

        if uri.query().is_some() {
            return Ok(Redirect::Temporary(upstream_with_query()).into());
        }

        if task.path.starts_with("api/") {
            let accept = req
                .headers()
                .get(header::ACCEPT)
                .and_then(|v| v.to_str().ok());
            let mirror_base = format!("{}/dart-pub", config.base_url.trim_end_matches('/'));
            return task
                .resolve_upstream()
                .rewrite_upstream_with_accept(
                    &intel_mission,
                    4096,
                    accept,
                    |content| content.replace(&origin, &mirror_base),
                    &config,
                )
                .await;
        }

        return Ok(Redirect::Temporary(upstream_with_query()).into());
    }

    if let Some(query) = uri.query() {
        return Ok(Redirect::Temporary(format!("{}?{}", task.upstream_url(), query)).into());
    }

    if task.path.starts_with("api/") {
        let accept = req
            .headers()
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok());
        let mirror_base = format!("{}/dart-pub", config.base_url.trim_end_matches('/'));
        Ok(task
            .resolve_upstream()
            .rewrite_upstream_with_accept(
                &intel_mission,
                4096,
                accept,
                |content| content.replace(&origin, &mirror_base),
                &config,
            )
            .await?)
    } else if task.path.starts_with("packages/") {
        Ok(task
            .resolve(&intel_mission, &config)
            .await?
            .stream_small_cached(config.direct_stream_size_kb, &intel_mission, &config)
            .await?)
    } else {
        Ok(Redirect::Permanent(task.upstream_url().to_string()).into())
    }
}

/// Rewrite package links in a PyPI Simple API (PEP 503 HTML or PEP 691 JSON) payload
/// so both official absolute (`https://files.pythonhosted.org/packages/...`) and
/// legacy relative (`../../packages/...`) URLs point at `{base_url}/pypi-packages`.
fn rewrite_pypi_simple_links(content: String, config: &Config) -> String {
    let target = format!("{}/pypi-packages", config.base_url.trim_end_matches('/'));
    let upstream_packages = config.endpoints.pypi_packages.trim_end_matches('/');
    let content = if !upstream_packages.is_empty() {
        content.replace(upstream_packages, &target)
    } else {
        content
    };
    content.replace("../../packages", &target)
}

pub async fn pypi(
    req: HttpRequest,
    path: IntelPath,
    uri: Uri,
    intel_mission: web::Data<IntelMission>,
    config: web::Data<Config>,
) -> Result<IntelResponse> {
    let origin = config
        .endpoints
        .pypi_simple
        .trim_end_matches('/')
        .to_string();
    let raw_path = path.to_string();
    // PyPI Simple API project pages live at `<simple>/<project>/`; append a trailing
    // slash to avoid an extra 301 redirect hop on every upstream request.
    let upstream_path = if raw_path.is_empty() || raw_path.ends_with('/') {
        raw_path
    } else {
        format!("{raw_path}/")
    };
    let task = Task {
        storage: "pypi",
        retry_limit: config.max_retries,
        origin,
        path: upstream_path,
    };

    if let Some(query) = uri.query() {
        return Ok(Redirect::Temporary(format!("{}?{}", task.upstream_url(), query)).into());
    }

    let accept = req
        .headers()
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok());

    if req.method() == Method::HEAD {
        let mut head_req = intel_mission.client.head(task.upstream_url());
        if let Some(accept) = accept {
            head_req = head_req.header(header::ACCEPT.as_str(), accept);
        }
        let upstream_resp = head_req.send().await?;
        let status = StatusCode::from_u16(upstream_resp.status().as_u16())
            .unwrap_or(StatusCode::BAD_GATEWAY);
        let mut resp = HttpResponse::build(status);
        if let Some(ct) = upstream_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
        {
            resp.content_type(ct);
        }
        return Ok(resp.finish().into());
    }

    task.resolve_upstream()
        .rewrite_upstream_with_accept(
            &intel_mission,
            16384,
            accept,
            |content| rewrite_pypi_simple_links(content, &config),
            &config,
        )
        .await
}

pub fn nix_intel(
    origin_injection: impl FnMut(&Endpoints) -> &str + Clone + Send + Sync + 'static,
    route: &'static str,
) -> Route {
    let handler = move |path: IntelPath,
                        uri: Uri,
                        intel_mission: web::Data<IntelMission>,
                        config: web::Data<Config>| {
        let mut origin_injection = origin_injection.clone();
        async move {
            let origin = origin_injection(&config.endpoints).to_string();
            let path = path.to_string();
            let task = Task {
                storage: route,
                retry_limit: config.max_retries,
                origin,
                path,
            };

            if let Some(query) = uri.query() {
                return Ok::<IntelResponse, Error>(
                    Redirect::Temporary(format!("{}?{}", task.upstream_url(), query)).into(),
                );
            }

            if task.path.starts_with("nar/") || task.path.ends_with(".narinfo") {
                match task
                    .resolve(&intel_mission, &config)
                    .await?
                    .reverse_proxy(&intel_mission)
                    .await
                {
                    Ok(resp) => Ok(resp.into()),
                    Err(Error::Http(status)) if status == StatusCode::NOT_FOUND => {
                        Ok(HttpResponse::NotFound().finish().into())
                    }
                    Err(Error::Reqwest(_)) => Ok(HttpResponse::NotFound().finish().into()),
                    Err(e) => Err(e),
                }
            } else if task.path == "nix-cache-info" {
                match task.resolve_upstream().reverse_proxy(&intel_mission).await {
                    Ok(resp) => Ok(resp.into()),
                    Err(Error::Http(status)) if status == StatusCode::NOT_FOUND => {
                        Ok(HttpResponse::NotFound().finish().into())
                    }
                    Err(Error::Reqwest(_)) => Ok(HttpResponse::NotFound().finish().into()),
                    Err(e) => Err(e),
                }
            } else {
                Ok(Redirect::Permanent(task.upstream_url().to_string()).into())
            }
        }
    };
    web::get().to(handler)
}

async fn serve_s3_only_key(
    s3_key: &str,
    intel_mission: &IntelMission,
    config: &Config,
) -> IntelResponse {
    let target = format!(
        "{}/{}/{}",
        config.s3.website_endpoint.trim_end_matches('/'),
        config.s3.bucket,
        s3_key
    );
    let Ok(url) = url::Url::parse(&target) else {
        return HttpResponse::NotFound().finish().into();
    };
    match intel_mission
        .prefetch_cache
        .s3_only_probe(s3_key, url.clone(), &intel_mission.prefetch_client)
        .await
    {
        S3OnlyProbe::Exists => Redirect::Temporary(url.to_string()).into(),
        S3OnlyProbe::Missing => HttpResponse::NotFound().finish().into(),
        S3OnlyProbe::Error => HttpResponse::BadGateway().finish().into(),
    }
}

pub async fn homebrew_bottles(
    path: IntelPath,
    intel_mission: web::Data<IntelMission>,
    config: web::Data<Config>,
) -> IntelResponse {
    let rel = &*path;
    if rel.is_empty() || rel == "bottles" {
        return HttpResponse::NotFound().finish().into();
    }
    // Bottles live in S3 under `homebrew-bottles/bottles/<filename>`.
    // Serve both standard flat `/homebrew-bottles/<filename>` and legacy
    // `/homebrew-bottles/bottles/<filename>` directly from S3 (returning 404
    // when absent so `brew` falls back cleanly to ghcr.io).
    let s3_key = if rel.starts_with("bottles/") || rel.contains('/') {
        format!("homebrew-bottles/{rel}")
    } else {
        format!("homebrew-bottles/bottles/{rel}")
    };
    serve_s3_only_key(&s3_key, &intel_mission, &config).await
}

pub async fn index(
    path: IntelPath,
    intel_mission: web::Data<IntelMission>,
    config: web::Data<Config>,
) -> IntelResponse {
    if config
        .endpoints
        .s3_only
        .iter()
        .any(|x| path.starts_with(x) && &*path != x)
    {
        return serve_s3_only_key(&path, &intel_mission, &config).await;
    }
    utils::no_route_for(&path).into()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use actix_http::{Request, body};
    use actix_web::App;
    use actix_web::dev::{Service, ServiceResponse};
    use actix_web::http::StatusCode;
    use actix_web::test::{TestRequest, call_service, init_service};
    use figment::Figment;
    use figment::providers::{Format, Toml};
    use figment::util::map;
    use httpmock::MockServer;
    use reqwest::ClientBuilder;
    use rstest::rstest;
    use serial_test::serial;
    use tokio::sync::mpsc::{Receiver, channel};
    use url::Url;

    use crate::common::{Config, EndpointOverride, IntelMission, Metrics, S3Health};
    use crate::s3_cache::PrefetchCache;
    use crate::{list, not_found, queue_length, storage::get_anonymous_s3_client};

    use super::*;

    async fn make_service() -> (
        impl Service<Request, Response = ServiceResponse, Error = actix_web::Error>,
        Arc<Config>,
        Receiver<Task>,
        MockServer,
    ) {
        let server = MockServer::start_async().await;
        let _mock = server.mock_async(|when, then| {
            when
                .method(httpmock::Method::GET)
                .path("/bucket/sjtug-internal/mirror-clone/releases/download/v0.1.7/mirror-clone.tar.gz");
            then.status(200).body("ok");
        }).await;
        let _mock_2 = server.mock_async(|when, then| {
            when
                .method(httpmock::Method::HEAD)
                .path("/bucket/sjtug-internal/mirror-clone/releases/download/v0.1.7/mirror-clone.tar.gz");
            then.status(200).body("");
        }).await;
        let _mock_3 = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path("/mirror-clone/releases/download/v0.1.7/mirror-clone-2333.tar.gz");
                then.status(200).body("");
            })
            .await;
        let _mock_4 = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path("/mirror-clone/releases/download/v0.1.7/mirror%2B%2B%2B-clone.tar.gz");
                then.status(200).body("");
            })
            .await;
        let mut _index_mocks = vec![];
        for (method, path, body) in [
            (
                httpmock::Method::GET,
                "/bucket/pytorch-wheels/simple/index.v1_html",
                "<a href=\"torch/\">torch</a>",
            ),
            (
                httpmock::Method::GET,
                "/bucket/pytorch-wheels/simple/index.v1_json",
                r#"{"meta":{"api-version":"1.0"},"projects":[{"name":"torch"}]}"#,
            ),
            (
                httpmock::Method::GET,
                "/bucket/pytorch-wheels/simple/torch/index.v1_html",
                "<h1>Links for torch</h1>",
            ),
            (
                httpmock::Method::GET,
                "/bucket/pytorch-wheels/simple/torch/index.v1_json",
                r#"{"meta":{"api-version":"1.1"},"name":"torch","versions":[],"files":[]}"#,
            ),
            (
                httpmock::Method::HEAD,
                "/bucket/pytorch-wheels/simple/torch/index.v1_html",
                "",
            ),
            (
                httpmock::Method::HEAD,
                "/bucket/pytorch-wheels/simple/torch/index.v1_json",
                "",
            ),
            (
                httpmock::Method::HEAD,
                "/bucket/pytorch-wheels/simple/typing-extensions/index.v1_html",
                "",
            ),
            (
                httpmock::Method::GET,
                "/whl/torch_stable.html",
                "legacy torch find-links",
            ),
            (
                httpmock::Method::GET,
                "/bucket/astral-wheels/simple/cpu/index.v1_json",
                r#"{"meta":{"api-version":"1.0"},"projects":[{"name":"pyg-lib"}]}"#,
            ),
        ] {
            _index_mocks.push(
                server
                    .mock_async(move |when, then| {
                        when.method(method).path(path);
                        then.status(200).body(body);
                    })
                    .await,
            );
        }
        let sjtug_internal = server.base_url();
        let figment = Figment::new()
            .join(("address", "127.0.0.1"))
            .join(("port", 8000))
            .join(("concurrent_download", 512))
            .join(("max_pending_task", 16384))
            .join(("endpoints", map!["sjtug_internal" => sjtug_internal]))
            .join(("s3.name", "Placeholder S3"))
            .join(("s3.endpoint", server.base_url()))
            .join(("s3.website_endpoint", server.base_url()))
            .join(("s3.bucket", "bucket"))
            .join(("direct_stream_size_kb", 0))
            .merge(Toml::file(crate::common::rocket_toml_path()).nested());
        let mut config: Config = figment.extract().expect("config");
        config.read_only = true;
        config.endpoints.pypi_packages = format!("{}/pypi/packages", server.base_url());
        config.endpoints.overrides.push(EndpointOverride {
            name: "pythonhosted-test".to_string(),
            pattern: PYPI_PACKAGES_METADATA_ORIGIN.to_string(),
            replace: format!("{}/pythonhosted/packages", server.base_url()),
        });
        config.endpoints.pytorch_wheels = format!("{}/whl", server.base_url());
        let config = Arc::new(config);

        let (tx, rx) = channel(1024);
        let client = ClientBuilder::new()
            .user_agent(&config.user_agent)
            .build()
            .unwrap();

        let mission = IntelMission {
            tx: Some(tx),
            client,
            prefetch_client: ClientBuilder::new()
                .user_agent(&config.user_agent)
                .build()
                .unwrap(),
            metrics: Arc::new(Metrics::default()),
            s3_health: S3Health::healthy(),
            s3_client: Arc::new(get_anonymous_s3_client(&config.s3)),
            prefetch_cache: Arc::new(PrefetchCache::new(Duration::from_secs(60))),
        };

        let app = App::new()
            .app_data(web::Data::new(mission.clone()))
            .app_data(web::Data::from(config.clone()))
            .route(
                "/{path:.+}",
                web::get()
                    .guard(guard::fn_guard(|ctx| {
                        ctx.head().uri.query() == Some("mirror_intel_list")
                    }))
                    .to(list),
            )
            .route(
                "/pypi-packages/{path:.+}",
                simple_intel_with_path_origin(
                    pypi_packages_origin,
                    "pypi-packages",
                    classify_cache_all,
                ),
            )
            .service(pypi_index_scope(
                "pytorch-wheels",
                "pytorch-wheels/simple",
                "pytorch-wheels",
                |c| &c.pytorch_wheels,
                wheels_route_classify,
            ))
            .service(pypi_index_scope(
                "astral-wheels",
                "astral-wheels/simple",
                "astral-wheels",
                |c| &c.astral_wheels,
                classify_cache_all,
            ))
            .route(
                "/sjtug-internal/{path:.+}",
                simple_intel(
                    |c| &c.sjtug_internal,
                    "sjtug-internal",
                    classify_with(sjtug_internal_allow),
                ),
            )
            .route(
                "/{path:.*}",
                web::route()
                    .guard(guard::Any(guard::Get()).or(guard::Head()))
                    .to(index),
            )
            .default_service(web::route().to(not_found))
            .wrap_fn(queue_length);

        let service = init_service(app).await;

        (service, config, rx, server)
    }

    fn exist_object() -> Task {
        Task {
            storage: "sjtug-internal",
            origin: "https://github.com/sjtug".to_string(),
            path: "mirror-clone/releases/download/v0.1.7/mirror-clone.tar.gz".to_string(),
            retry_limit: 3,
        }
    }

    fn missing_object() -> Task {
        Task {
            storage: "sjtug-internal",
            origin: "https://github.com/sjtug".to_string(),
            path: "mirror-clone/releases/download/v0.1.7/mirror-clone-2333.tar.gz".to_string(),
            retry_limit: 3,
        }
    }

    fn forbidden_object() -> Task {
        Task {
            storage: "sjtug-internal",
            origin: "https://github.com/sjtug".to_string(),
            path: "mirror-clone/releases/download/v0.1.7/forbidden/mirror-clone.tar.gz".to_string(),
            retry_limit: 3,
        }
    }

    fn upstream_url(task: &Task, config: &Config) -> Url {
        Url::parse(&format!(
            "{}/{}",
            config.endpoints.sjtug_internal, task.path
        ))
        .expect("invalid test upstream url")
    }

    // NOTE: Set `#[serial(cwd_env)]` to avoid race condition between testcases
    #[rstest]
    #[case(
        Method::GET,
        exist_object(),
        StatusCode::MOVED_PERMANENTLY,
        Task::cached_url
    )]
    #[case(
        Method::HEAD,
        exist_object(),
        StatusCode::MOVED_PERMANENTLY,
        Task::cached_url
    )]
    #[case(Method::GET, missing_object(), StatusCode::FOUND, upstream_url)]
    #[case(Method::HEAD, missing_object(), StatusCode::FOUND, upstream_url)]
    #[case(
        Method::GET,
        forbidden_object(),
        StatusCode::MOVED_PERMANENTLY,
        upstream_url
    )]
    #[case(
        Method::HEAD,
        forbidden_object(),
        StatusCode::MOVED_PERMANENTLY,
        upstream_url
    )]
    #[serial(cwd_env)]
    #[tokio::test]
    async fn test_get_head(
        #[case] method: Method,
        #[case] object: Task,
        #[case] expected_status: StatusCode,
        #[case] expected_location_injection: impl FnOnce(&Task, &Config) -> Url,
    ) {
        // if an object is filtered, we should permanently redirect users to upstream
        let (service, config, _rx, _server) = make_service().await;
        let req = TestRequest::default()
            .method(method)
            .uri(object.root_path().as_str())
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), expected_status);
        assert_eq!(
            resp.headers().get("Location").unwrap().to_str().unwrap(),
            expected_location_injection(&object, &config).as_str()
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn pypi_package_routes_choose_origins_by_metadata_suffix() {
        let (service, config, mut rx, server) = make_service().await;
        let metadata_path = "ab/example-1.0-py3-none-any.whl.metadata";
        let wheel_path = "ab/example-1.0-py3-none-any.whl";

        let metadata_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path(format!("/pythonhosted/packages/{metadata_path}"));
                then.status(200);
            })
            .await;
        let wrong_normal_sidecar_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path(format!("/pypi/packages/{metadata_path}"));
                then.status(200);
            })
            .await;
        let wheel_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path(format!("/pypi/packages/{wheel_path}"));
                then.status(200);
            })
            .await;
        let wrong_metadata_wheel_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path(format!("/pythonhosted/packages/{wheel_path}"));
                then.status(200);
            })
            .await;

        let req = TestRequest::get()
            .uri(&format!("/pypi-packages/{metadata_path}"))
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers().get("Location").unwrap().to_str().unwrap(),
            format!("{PYPI_PACKAGES_METADATA_ORIGIN}/{metadata_path}")
        );
        let task = rx.recv().await.unwrap();
        assert_eq!(task.storage, "pypi-packages");
        assert_eq!(task.origin, PYPI_PACKAGES_METADATA_ORIGIN);
        assert_eq!(task.path, metadata_path);

        let req = TestRequest::get()
            .uri(&format!("/pypi-packages/{wheel_path}"))
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers().get("Location").unwrap().to_str().unwrap(),
            format!("{}/{wheel_path}", config.endpoints.pypi_packages)
        );
        let task = rx.recv().await.unwrap();
        assert_eq!(task.storage, "pypi-packages");
        assert_eq!(task.origin, config.endpoints.pypi_packages);
        assert_eq!(task.path, wheel_path);

        metadata_head.assert_calls_async(1).await;
        wrong_normal_sidecar_head.assert_calls_async(0).await;
        wheel_head.assert_calls_async(1).await;
        wrong_metadata_wheel_head.assert_calls_async(0).await;
    }

    fn is_index_for(name: &str) -> impl FnOnce(&str) + '_ {
        move |resp| {
            // assert!(
            //     resp.contains(&format!("<title>Index of {}/</title>", name))
            // );
            assert!(!resp.contains(&format!("No route for {}.", name)));
        }
    }

    #[rstest]
    #[case("/pytorch-wheels/", is_index_for("pytorch-wheels"))]
    #[case("/pytorch-wheels/?mirror_intel_list", is_index_for("pytorch-wheels"))]
    #[case("/pytorch-wheels?mirror_intel_list", is_index_for("pytorch-wheels"))]
    #[serial(cwd_env)]
    #[tokio::test]
    async fn test_index_list_page(#[case] url: &str, #[case] assert_f: impl FnOnce(&str)) {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get().uri(url).to_request();
        let resp = call_service(&service, req).await;
        let body = body::to_bytes(resp.into_body()).await.unwrap();
        let text = std::str::from_utf8(&body).unwrap();
        assert_f(text);
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn pytorch_root_negotiates_pep_691_json() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/")
            .insert_header((
                "Accept",
                "application/vnd.pypi.simple.v1+json, text/html;q=0.01",
            ))
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get("Content-Type").unwrap(),
            "application/vnd.pypi.simple.v1+json"
        );
        assert_eq!(resp.headers().get("Vary").unwrap(), "Accept");
        assert_eq!(
            resp.headers().get("Cache-Control").unwrap(),
            "public, max-age=300"
        );
        let body = body::to_bytes(resp.into_body()).await.unwrap();
        let json = std::str::from_utf8(&body).unwrap();
        assert!(json.contains(r#""projects":[{"name":"torch"}]"#));
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn latest_json_request_returns_concrete_v1_content_type() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/")
            .insert_header(("Accept", "application/vnd.pypi.simple.latest+json"))
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get("Content-Type").unwrap(),
            "application/vnd.pypi.simple.v1+json"
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn astral_channel_index_scope_serves_an_independent_repository() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/astral-wheels/cpu/")
            .insert_header(("Accept", "application/vnd.pypi.simple.v1+json"))
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body()).await.unwrap();
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains(r#""name":"pyg-lib""#)
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn pytorch_nested_project_serves_generated_html() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/torch/")
            .insert_header(("Accept", "application/vnd.pypi.simple.v1+html"))
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get("Content-Type").unwrap(),
            "application/vnd.pypi.simple.v1+html; charset=utf-8"
        );
        let body = body::to_bytes(resp.into_body()).await.unwrap();
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("Links for torch")
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn pytorch_project_name_redirects_to_normalized_name() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/Typing_Extensions/")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            resp.headers().get("Location").unwrap(),
            "/pytorch-wheels/typing-extensions/"
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn slashless_project_redirects_to_trailing_slash() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/torch?client=pip")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            resp.headers().get("Location").unwrap(),
            "/pytorch-wheels/torch/?client=pip"
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn slashless_project_redirects_to_normalized_name() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/Typing_Extensions")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            resp.headers().get("Location").unwrap(),
            "/pytorch-wheels/typing-extensions/"
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn pytorch_root_without_slash_redirects_to_canonical_url() {
        let (service, _config, _rx, _server) = make_service().await;
        let req = TestRequest::get().uri("/pytorch-wheels").to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(resp.headers().get("Location").unwrap(), "/pytorch-wheels/");
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn test_url_segment() {
        // this case is to test if we could process escaped URL correctly
        let (service, config, _rx, _server) = make_service().await;
        let object = Task {
            storage: "sjtug-internal",
            origin: "https://github.com/sjtug".to_string(),
            path: "mirror-clone/releases/download/v0.1.7/mirror%2B%2B%2B-clone.tar.gz".to_string(),
            retry_limit: 3,
        };
        let req = TestRequest::default()
            .method(Method::HEAD)
            .uri(object.root_path().as_str())
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers().get("Location").unwrap().to_str().unwrap(),
            upstream_url(&object, &config).as_str()
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn test_url_segment_fail() {
        // this case is to test if we could process escaped URL correctly
        let (service, _, _rx, _server) = make_service().await;
        let object = Task {
            storage: "sjtug-internal",
            origin: "https://github.com/sjtug".to_string(),
            path: "mirror-clone/releases/download/v0.1.7/.mirror%2B%2B%2B-clone.tar.gz".to_string(),
            retry_limit: 3,
        };
        let req = TestRequest::default()
            .method(Method::HEAD)
            .uri(object.root_path().as_str())
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn test_url_segment_query() {
        // this case is to test if we could process escaped URL correctly
        let (service, config, _rx, _server) = make_service().await;
        let object = Task {
            storage: "sjtug-internal",
            origin: "https://github.com/sjtug".to_string(),
            path:
                "mirror-clone/releases/download/v0.1.7/mirror-clone.tar.gz?ci=233333&ci2=23333333"
                    .to_string(),
            retry_limit: 3,
        };
        let req = TestRequest::get()
            .uri(object.root_path().as_str())
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers().get("Location").unwrap(),
            upstream_url(&object, &config).as_str()
        );
    }

    #[test]
    fn test_flutter_allow() {
        let config = Config::default();
        assert!(!flutter_allow(&config, "releases/releases_windows.json"));
        assert!(!flutter_allow(&config, "releases/releases_linux.json"));
        assert!(flutter_allow(
            &config,
            "releases/stable/linux/flutter_linux_1.17.0-stable.tar.xz",
        ));
        assert!(flutter_allow(
            &config,
            "flutter/069b3cf8f093d44ec4bae1319cbfdc4f8b4753b6/android-arm/artifacts.zip",
        ));
        assert!(flutter_allow(
            &config,
            "flutter/fonts/03bdd42a57aff5c496859f38d29825843d7fe68e/fonts.zip",
        ));
        assert!(!flutter_allow(&config, "flutter/coverage/lcov.info"));
    }

    #[test]
    fn pypi_package_origin_selects_all_metadata_sidecars() {
        let endpoints = Endpoints {
            pypi_packages: "https://packages.example".to_string(),
            ..Default::default()
        };

        assert_eq!(
            pypi_packages_origin(&endpoints, "example-1.0-py3-none-any.whl.metadata"),
            PYPI_PACKAGES_METADATA_ORIGIN
        );
        assert_eq!(
            pypi_packages_origin(&endpoints, "example-1.0.tar.gz.metadata"),
            PYPI_PACKAGES_METADATA_ORIGIN
        );
        assert_eq!(
            pypi_packages_origin(&endpoints, "example-1.0-py3-none-any.whl"),
            endpoints.pypi_packages
        );
    }

    #[test]
    fn test_wheels_route_classify() {
        let config = Config::default();
        // The exact historical find-links page keeps its reverse-proxy behavior.
        assert!(matches!(
            wheels_route_classify(&config, "torch_stable.html"),
            RouteAction::Proxy
        ));
        // Other legacy HTML pages are not dynamically proxied.
        assert!(matches!(
            wheels_route_classify(&config, "other.html"),
            RouteAction::NotFound
        ));
        // .whl files are cached
        assert!(matches!(
            wheels_route_classify(&config, "torch-2.0.0-cp311-cp311-manylinux.whl"),
            RouteAction::Cache
        ));
        // Invalid #sha256 fragment → Cache (smart cache handles unknown paths)
        assert!(matches!(
            wheels_route_classify(
                &config,
                "torch-2.0.0-cp311-cp311-manylinux.whl#sha256=0123456789abcdef"
            ),
            RouteAction::Cache
        ));
        // Valid .whl with hash → cache
        assert!(matches!(
            wheels_route_classify(
                &config,
                "cpu/torch-2.11.0%2Bcpu-cp314-cp314t-manylinux_2_28_x86_64.whl"
            ),
            RouteAction::Cache
        ));
        assert!(matches!(
            wheels_route_classify(
                &config,
                "cu130/torch-2.11.0%2Bcu130-cp314-cp314t-manylinux_2_28_x86_64.whl"
            ),
            RouteAction::Cache
        ));
        // Source archives and installers → redirect to upstream
        assert!(matches!(
            wheels_route_classify(&config, "torch-2.0.0.tar.gz"),
            RouteAction::Redirect
        ));
        assert!(matches!(
            wheels_route_classify(&config, "torch-2.0.0.zip"),
            RouteAction::Redirect
        ));
        assert!(matches!(
            wheels_route_classify(&config, "torch-2.0.0-cp311-cp311-win_amd64.exe"),
            RouteAction::Redirect
        ));
        // Unknown paths (directory indexes, etc.) → Cache (smart cache strategy)
        assert!(matches!(
            wheels_route_classify(&config, "torch"),
            RouteAction::Cache
        ));
        assert!(matches!(
            wheels_route_classify(&config, "cu130/torch"),
            RouteAction::Cache
        ));
    }

    #[test]
    fn test_task_override() {
        let mut task = Task {
            storage: "flutter_infra",
            retry_limit: 233,
            origin: "https://storage.flutter-io.cn/".to_string(),
            path: "test".to_string(),
        };
        task.apply_override(&[EndpointOverride {
            name: "flutter".to_string(),
            pattern: "https://storage.flutter-io.cn/".to_string(),
            replace: "https://storage.googleapis.com/".to_string(),
        }]);
        assert_eq!(task.origin, "https://storage.googleapis.com/");
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn legacy_torch_stable_get_reverse_proxies_upstream() {
        let (service, _, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/torch_stable.html")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body::to_bytes(resp.into_body()).await.unwrap();
        assert_eq!(body, "legacy torch find-links");
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn legacy_torch_stable_head_returns_ok() {
        let (service, _, _rx, _server) = make_service().await;
        let req = TestRequest::default()
            .method(Method::HEAD)
            .uri("/pytorch-wheels/torch_stable.html")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(!resp.headers().contains_key("Location"));
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn legacy_torch_stable_query_redirects_upstream() {
        let (service, config, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/torch_stable.html?legacy=1")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers().get("Location").unwrap().to_str().unwrap(),
            format!(
                "{}/torch_stable.html?legacy=1",
                config.endpoints.pytorch_wheels
            )
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn other_legacy_html_remains_not_found_with_query() {
        let (service, _, _rx, _server) = make_service().await;
        let req = TestRequest::get()
            .uri("/pytorch-wheels/other.html?legacy=1")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn test_rewrite_pypi_simple_links_official_and_relative() {
        let mut config = Config {
            base_url: "https://mirror.sjtu.edu.cn".to_string(),
            ..Default::default()
        };
        config.endpoints.pypi_packages = "https://files.pythonhosted.org/packages".to_string();

        let official_html = r#"<a href="https://files.pythonhosted.org/packages/1e/db/requests-2.32.5.whl#sha256=abc">requests-2.32.5.whl</a>"#;
        assert_eq!(
            rewrite_pypi_simple_links(official_html.to_string(), &config),
            r#"<a href="https://mirror.sjtu.edu.cn/pypi-packages/1e/db/requests-2.32.5.whl#sha256=abc">requests-2.32.5.whl</a>"#
        );

        let official_json = r#"{"files":[{"filename":"requests-2.32.5.whl","url":"https://files.pythonhosted.org/packages/1e/db/requests-2.32.5.whl"}]}"#;
        assert_eq!(
            rewrite_pypi_simple_links(official_json.to_string(), &config),
            r#"{"files":[{"filename":"requests-2.32.5.whl","url":"https://mirror.sjtu.edu.cn/pypi-packages/1e/db/requests-2.32.5.whl"}]}"#
        );

        let relative_html =
            r#"<a href="../../packages/62/35/requests-0.10.0.tar.gz">requests-0.10.0.tar.gz</a>"#;
        assert_eq!(
            rewrite_pypi_simple_links(relative_html.to_string(), &config),
            r#"<a href="https://mirror.sjtu.edu.cn/pypi-packages/62/35/requests-0.10.0.tar.gz">requests-0.10.0.tar.gz</a>"#
        );
    }

    #[test]
    fn test_github_release() {
        let mut config = Config::default();
        config.github_release.allow.push("sjtug/lug/".to_string());
        assert!(github_release_allow(
            &config,
            "sjtug/lug/releases/download/v0.0.0/test.txt",
        ));
        assert!(!github_release_allow(
            &config,
            "sjtug/lug/2333/releases/download/v0.0.0/test.txt",
        ));
        assert!(!github_release_allow(
            &config,
            "sjtug/lug2/releases/download/v0.0.0/test.txt",
        ));
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn s3_only_get_and_head_redirect_when_object_exists() {
        let (service, config, _rx, server) = make_service().await;
        let s3_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path("/bucket/voidlinux/current/x86_64-repodata");
                then.status(200);
            })
            .await;

        let expected = format!(
            "{}/{}/voidlinux/current/x86_64-repodata",
            config.s3.website_endpoint, config.s3.bucket
        );

        let head_req = TestRequest::default()
            .method(Method::HEAD)
            .uri("/voidlinux/current/x86_64-repodata")
            .to_request();
        let head_resp = call_service(&service, head_req).await;
        assert_eq!(head_resp.status(), StatusCode::FOUND);
        assert_eq!(
            head_resp
                .headers()
                .get("Location")
                .unwrap()
                .to_str()
                .unwrap(),
            expected
        );

        let get_req = TestRequest::get()
            .uri("/voidlinux/current/x86_64-repodata")
            .to_request();
        let get_resp = call_service(&service, get_req).await;
        assert_eq!(get_resp.status(), StatusCode::FOUND);
        assert_eq!(
            get_resp
                .headers()
                .get("Location")
                .unwrap()
                .to_str()
                .unwrap(),
            expected
        );

        // Second request should reuse the positive probe cache.
        s3_head.assert_calls_async(1).await;
    }

    #[rstest]
    #[case(403)]
    #[case(404)]
    #[serial(cwd_env)]
    #[tokio::test]
    async fn s3_only_get_and_head_return_404_when_s3_object_missing(#[case] s3_status: u16) {
        let (service, _config, _rx, server) = make_service().await;
        let s3_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path("/bucket/voidlinux/current/missing.zst");
                then.status(s3_status);
            })
            .await;

        let head_req = TestRequest::default()
            .method(Method::HEAD)
            .uri("/voidlinux/current/missing.zst")
            .to_request();
        let head_resp = call_service(&service, head_req).await;
        assert_eq!(head_resp.status(), StatusCode::NOT_FOUND);
        assert!(!head_resp.headers().contains_key("Location"));

        let get_req = TestRequest::get()
            .uri("/voidlinux/current/missing.zst")
            .to_request();
        let get_resp = call_service(&service, get_req).await;
        assert_eq!(get_resp.status(), StatusCode::NOT_FOUND);
        assert!(!get_resp.headers().contains_key("Location"));

        s3_head.assert_calls_async(1).await;
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn s3_only_returns_502_on_transient_s3_error() {
        let (service, _config, _rx, server) = make_service().await;
        let s3_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path("/bucket/voidlinux/current/transient.zst");
                then.status(503);
            })
            .await;

        let req = TestRequest::get()
            .uri("/voidlinux/current/transient.zst")
            .to_request();
        let resp = call_service(&service, req).await;
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        s3_head.assert_calls_async(1).await;
    }

    async fn make_configured_service(
        dart_pub_local_path: Option<PathBuf>,
    ) -> (
        impl actix_web::dev::Service<
            actix_http::Request,
            Response = actix_web::dev::ServiceResponse,
            Error = actix_web::Error,
        >,
        Arc<Config>,
        Receiver<Task>,
        MockServer,
    ) {
        let server = MockServer::start_async().await;
        let figment = Figment::new()
            .join(("address", "127.0.0.1"))
            .join(("port", 8000))
            .join(("concurrent_download", 4))
            .join(("max_pending_task", 128))
            .join(("s3.name", "Placeholder S3"))
            .join(("s3.endpoint", server.base_url()))
            .join(("s3.website_endpoint", server.base_url()))
            .join(("s3.bucket", "bucket"))
            .join(("direct_stream_size_kb", 0))
            .merge(Toml::file(crate::common::rocket_toml_path()).nested());
        let mut config: Config = figment.extract().expect("config");
        config.base_url = "https://mirror.sjtu.edu.cn".to_string();
        config.endpoints.dart_pub = format!("{}/pub-upstream", server.base_url());
        config.endpoints.dart_pub_local_path = dart_pub_local_path;
        let config = Arc::new(config);

        let (tx, rx) = channel(128);
        let client = ClientBuilder::new()
            .user_agent(&config.user_agent)
            .build()
            .unwrap();
        let mission = IntelMission {
            tx: Some(tx),
            client,
            prefetch_client: ClientBuilder::new()
                .user_agent(&config.user_agent)
                .build()
                .unwrap(),
            metrics: Arc::new(Metrics::default()),
            s3_health: S3Health::healthy(),
            s3_client: Arc::new(get_anonymous_s3_client(&config.s3)),
            prefetch_cache: Arc::new(PrefetchCache::new(Duration::from_secs(60))),
        };

        let app = App::new()
            .app_data(web::Data::new(mission))
            .app_data(web::Data::from(config.clone()))
            .configure(configure_repo_routes)
            .default_service(web::route().to(not_found));

        let service = init_service(app).await;
        (service, config, rx, server)
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn dart_pub_local_serves_archives_and_packages_hits() {
        let dir = tempfile::tempdir().unwrap();
        let http_ver_dir = dir.path().join("packages/http/versions");
        let intl_ver_dir = dir.path().join("packages/intl/versions");
        let lint_ver_dir = dir.path().join("packages/flutter_lints/versions");
        std::fs::create_dir_all(&http_ver_dir).unwrap();
        std::fs::create_dir_all(&intl_ver_dir).unwrap();
        std::fs::create_dir_all(&lint_ver_dir).unwrap();
        std::fs::write(http_ver_dir.join("1.2.1.tar.gz"), b"http-tarball-bytes").unwrap();
        std::fs::write(intl_ver_dir.join("0.19.0+1.tar.gz"), b"intl-plus-bytes").unwrap();
        std::fs::write(lint_ver_dir.join("3.0.1-dev.1.tar.gz"), b"lints-prerelease").unwrap();

        let (service, _config, mut rx, _server) =
            make_configured_service(Some(dir.path().to_path_buf())).await;

        for (uri, expected_body) in [
            (
                "/dart-pub/api/archives/http-1.2.1.tar.gz",
                b"http-tarball-bytes".as_slice(),
            ),
            (
                "/dart-pub/api/archives/intl-0.19.0%2B1.tar.gz",
                b"intl-plus-bytes".as_slice(),
            ),
            (
                "/dart-pub/api/archives/intl-0.19.0+1.tar.gz",
                b"intl-plus-bytes".as_slice(),
            ),
            (
                "/dart-pub/api/archives/flutter_lints-3.0.1-dev.1.tar.gz",
                b"lints-prerelease".as_slice(),
            ),
            (
                "/dart-pub/packages/http/versions/1.2.1.tar.gz",
                b"http-tarball-bytes".as_slice(),
            ),
            (
                "/dart-pub/packages/intl/versions/0.19.0%2B1.tar.gz",
                b"intl-plus-bytes".as_slice(),
            ),
        ] {
            let get_resp = call_service(&service, TestRequest::get().uri(uri).to_request()).await;
            assert_eq!(get_resp.status(), StatusCode::OK, "GET {uri}");
            assert_eq!(
                get_resp.headers().get(header::CONTENT_TYPE).unwrap(),
                "application/gzip"
            );
            assert_eq!(
                get_resp.headers().get(header::ACCEPT_RANGES).unwrap(),
                "bytes"
            );
            assert!(get_resp.headers().contains_key(header::LAST_MODIFIED));
            let bytes = body::to_bytes(get_resp.into_body()).await.unwrap();
            assert_eq!(bytes.as_ref(), expected_body, "GET body {uri}");

            let head_resp = call_service(
                &service,
                TestRequest::default()
                    .method(Method::HEAD)
                    .uri(uri)
                    .to_request(),
            )
            .await;
            assert_eq!(head_resp.status(), StatusCode::OK, "HEAD {uri}");
            assert_eq!(
                actix_web::body::MessageBody::size(head_resp.response().body()),
                actix_web::body::BodySize::Sized(expected_body.len() as u64),
                "HEAD body size {uri}"
            );
            let head_bytes = body::to_bytes(head_resp.into_body()).await.unwrap();
            assert!(head_bytes.is_empty());
        }

        // Byte range requests: 206 Partial Content and 416 Range Not Satisfiable.
        let range_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/dart-pub/api/archives/http-1.2.1.tar.gz")
                .insert_header((header::RANGE, "bytes=5-11"))
                .to_request(),
        )
        .await;
        assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            range_resp.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 5-11/18"
        );
        let range_bytes = body::to_bytes(range_resp.into_body()).await.unwrap();
        assert_eq!(range_bytes.as_ref(), b"tarball");

        let suffix_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/dart-pub/api/archives/http-1.2.1.tar.gz")
                .insert_header((header::RANGE, "bytes=-5"))
                .to_request(),
        )
        .await;
        assert_eq!(suffix_resp.status(), StatusCode::PARTIAL_CONTENT);
        let suffix_bytes = body::to_bytes(suffix_resp.into_body()).await.unwrap();
        assert_eq!(suffix_bytes.as_ref(), b"bytes");

        let bad_range_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/dart-pub/api/archives/http-1.2.1.tar.gz")
                .insert_header((header::RANGE, "bytes=999-1000"))
                .to_request(),
        )
        .await;
        assert_eq!(bad_range_resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            bad_range_resp.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes */18"
        );

        assert!(rx.try_recv().is_err(), "no S3 download tasks enqueued");
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn dart_pub_local_redirects_misses_and_rewrites_live_api() {
        let dir = tempfile::tempdir().unwrap();
        let (service, config, mut rx, server) =
            make_configured_service(Some(dir.path().to_path_buf())).await;

        let api_ok = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::GET)
                    .path("/pub-upstream/api/packages/http")
                    .header("accept", "application/vnd.pub.v2+json");
                then.status(200)
                    .header("content-type", "application/vnd.pub.v2+json")
                    .body(format!(
                        r#"{{"name":"http","archive_url":"{}/api/archives/http-1.2.1.tar.gz"}}"#,
                        config.endpoints.dart_pub
                    ));
            })
            .await;

        let api_missing = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::GET)
                    .path("/pub-upstream/api/packages/does_not_exist");
                then.status(404);
            })
            .await;

        // Live API metadata is rewritten to mirror base_url and forwards Accept.
        let api_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/dart-pub/api/packages/http")
                .insert_header((header::ACCEPT, "application/vnd.pub.v2+json"))
                .to_request(),
        )
        .await;
        assert_eq!(api_resp.status(), StatusCode::OK);
        let api_body = body::to_bytes(api_resp.into_body()).await.unwrap();
        let api_text = std::str::from_utf8(&api_body).unwrap();
        assert!(
            api_text.contains("https://mirror.sjtu.edu.cn/dart-pub/api/archives/http-1.2.1.tar.gz"),
            "unexpected rewritten body: {api_text}"
        );
        api_ok.assert_calls_async(1).await;

        // Upstream 404 propagates as 404.
        let missing_pkg_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/dart-pub/api/packages/does_not_exist")
                .to_request(),
        )
        .await;
        assert_eq!(missing_pkg_resp.status(), StatusCode::NOT_FOUND);
        api_missing.assert_calls_async(1).await;

        // Missing local archives and legacy package paths redirect 302 to upstream without touching S3.
        for (uri, expected_suffix) in [
            (
                "/dart-pub/api/archives/http-9.9.9.tar.gz",
                "/api/archives/http-9.9.9.tar.gz",
            ),
            (
                "/dart-pub/packages/http/versions/9.9.9.tar.gz",
                "/packages/http/versions/9.9.9.tar.gz",
            ),
            ("/dart-pub/api/search?q=http", "/api/search?q=http"),
            ("/dart-pub/", ""),
        ] {
            let resp = call_service(&service, TestRequest::get().uri(uri).to_request()).await;
            assert_eq!(resp.status(), StatusCode::FOUND, "GET {uri}");
            assert_eq!(
                resp.headers()
                    .get(header::LOCATION)
                    .unwrap()
                    .to_str()
                    .unwrap(),
                format!("{}{}", config.endpoints.dart_pub, expected_suffix)
            );
        }

        // Encoded traversal attempts must never read outside local_root.
        std::fs::write(dir.path().join("secret.tar.gz"), b"secret").unwrap();
        let dot_traversal_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/dart-pub/packages/..%2Fsecret.tar.gz")
                .to_request(),
        )
        .await;
        assert_eq!(dot_traversal_resp.status(), StatusCode::NOT_FOUND);

        let mid_traversal_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/dart-pub/packages/a%2F..%2F..%2Fsecret.tar.gz")
                .to_request(),
        )
        .await;
        assert_eq!(mid_traversal_resp.status(), StatusCode::FOUND);

        assert!(rx.try_recv().is_err(), "no S3 download tasks enqueued");
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn homebrew_bottles_serves_flat_and_legacy_bottles_from_s3_and_404s_misses() {
        let (service, config, mut rx, server) = make_configured_service(None).await;
        let hit_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD).path(
                    "/bucket/homebrew-bottles/bottles/gat-0.31.2.arm64_sequoia.bottle.tar.gz",
                );
                then.status(200);
            })
            .await;
        let miss_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD).path(
                    "/bucket/homebrew-bottles/bottles/missing-1.0.arm64_sequoia.bottle.tar.gz",
                );
                then.status(403);
            })
            .await;

        let expected = format!(
            "{}/{}/homebrew-bottles/bottles/gat-0.31.2.arm64_sequoia.bottle.tar.gz",
            config.s3.website_endpoint, config.s3.bucket
        );

        // Standard flat MirrorZ URL maps to S3 homebrew-bottles/bottles/<filename>.
        for uri in [
            "/homebrew-bottles/gat-0.31.2.arm64_sequoia.bottle.tar.gz",
            "/homebrew-bottles/bottles/gat-0.31.2.arm64_sequoia.bottle.tar.gz",
        ] {
            let get_resp = call_service(&service, TestRequest::get().uri(uri).to_request()).await;
            assert_eq!(get_resp.status(), StatusCode::FOUND, "GET {uri}");
            assert_eq!(
                get_resp
                    .headers()
                    .get("Location")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                expected
            );

            let head_resp = call_service(
                &service,
                TestRequest::default()
                    .method(Method::HEAD)
                    .uri(uri)
                    .to_request(),
            )
            .await;
            assert_eq!(head_resp.status(), StatusCode::FOUND, "HEAD {uri}");
            assert_eq!(
                head_resp
                    .headers()
                    .get("Location")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                expected
            );
        }
        // Both flat and legacy paths share the same S3 probe cache key.
        hit_head.assert_calls_async(1).await;

        // Missing objects return 404 (not 302 to Bintray or S3 403).
        for uri in [
            "/homebrew-bottles/missing-1.0.arm64_sequoia.bottle.tar.gz",
            "/homebrew-bottles/bottles/missing-1.0.arm64_sequoia.bottle.tar.gz",
            "/homebrew-bottles/bottles",
        ] {
            let resp = call_service(&service, TestRequest::get().uri(uri).to_request()).await;
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "GET {uri}");
            assert!(!resp.headers().contains_key("Location"));
        }
        miss_head.assert_calls_async(1).await;
        assert!(
            rx.try_recv().is_err(),
            "no background download tasks enqueued"
        );
    }

    #[serial(cwd_env)]
    #[tokio::test]
    async fn gradle_distributions_routes_zip_to_s3_and_non_zip_to_upstream() {
        let (service, config, mut rx, server) = make_configured_service(None).await;
        let hit_head = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD)
                    .path("/bucket/gradle/distributions/gradle-8.1-bin.zip");
                then.status(200);
            })
            .await;
        let hit_get = server
            .mock_async(|when, then| {
                when.method(httpmock::Method::GET)
                    .path("/bucket/gradle/distributions/gradle-8.1-bin.zip");
                then.status(200).body("zip-bytes");
            })
            .await;

        let expected_s3 = format!(
            "{}/{}/gradle/distributions/gradle-8.1-bin.zip",
            config.s3.website_endpoint, config.s3.bucket
        );
        let get_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/gradle/distributions/gradle-8.1-bin.zip")
                .to_request(),
        )
        .await;
        assert_eq!(get_resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            get_resp
                .headers()
                .get("Location")
                .unwrap()
                .to_str()
                .unwrap(),
            expected_s3
        );
        hit_get.assert_calls_async(1).await;

        let head_resp = call_service(
            &service,
            TestRequest::default()
                .method(Method::HEAD)
                .uri("/gradle/distributions/gradle-8.1-bin.zip")
                .to_request(),
        )
        .await;
        assert_eq!(head_resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            head_resp
                .headers()
                .get("Location")
                .unwrap()
                .to_str()
                .unwrap(),
            expected_s3
        );
        // 1 HEAD for prefetch cache check (cached for second request) + 1 HEAD for resolve_no_content.
        hit_head.assert_calls_async(2).await;

        let sha_resp = call_service(
            &service,
            TestRequest::get()
                .uri("/gradle/distributions/gradle-8.1-bin.zip.sha256")
                .to_request(),
        )
        .await;
        assert_eq!(sha_resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            sha_resp
                .headers()
                .get("Location")
                .unwrap()
                .to_str()
                .unwrap(),
            format!(
                "{}/gradle-8.1-bin.zip.sha256",
                config.endpoints.gradle_distribution
            )
        );
        assert!(
            rx.try_recv().is_err(),
            "no background download tasks enqueued"
        );
    }
}
