//! Unified `/flutter/*` routes and on-demand S3 caching for `download.flutter.io`
//! and `dart-archive`.
//!
//! Serves:
//! - `/flutter/` — landing page linking all Flutter sub-endpoints and MirrorZ Help.
//! - `/flutter/flutter_infra/{path:.+}` and `/flutter/flutter_infra_release/{path:.+}`
//!   (plus legacy `/flutter_infra/{path:.+}` and `/flutter_infra_release/{path:.+}`) —
//!   share a cache when their origins match, with trailing-slash directory requests
//!   delegated to `browse::list_for_path` so SDK download directories work without
//!   requiring `?mirror_intel_list`.
//! - `/flutter/download.flutter.io/{path:.+}` and legacy `/download.flutter.io/{path:.+}` —
//!   on-demand S3 caching for immutable `io/flutter/...` Maven artifacts under S3
//!   prefix `download.flutter.io` (mutable metadata and non-Flutter probes redirect).
//! - `/flutter/dart-archive/{path:.+}` — on-demand S3 caching for immutable
//!   versioned Dart SDK releases under S3 prefix `dart-archive` (`latest/` redirects).

use std::sync::LazyLock;

use actix_web::http::{Method, Uri, header};
use actix_web::{HttpRequest, HttpResponse, Route, guard, web};
use regex::Regex;

use crate::browse;
use crate::common::{Config, Endpoints, IntelMission};
use crate::intel_path::IntelPath;
use crate::repos::{SimpleRequest, classify_with, flutter_allow, simple_intel_response};

const MAVEN_IMMUTABLE_EXTS: &[&str] = &[
    ".jar", ".pom", ".aar", ".module", ".zip", ".sha1", ".sha256", ".sha512", ".md5", ".asc",
];

pub fn configure_routes(config: &mut web::ServiceConfig) {
    config
        .route("/flutter", slash_redirect("/flutter/"))
        .route("/flutter/", get_or_head().to(flutter_index));

    let infra = [
        "flutter/flutter_infra",
        "flutter/flutter_infra_release",
        "flutter_infra",
        "flutter_infra_release",
    ];
    for prefix in infra.into_iter().chain([
        "flutter/download.flutter.io",
        "download.flutter.io",
        "flutter/dart-archive",
    ]) {
        let root = format!("/{prefix}/");
        config.route(&format!("/{prefix}"), slash_redirect(root.clone()));
        config.route(
            &root,
            get_or_head().to(
                move |config: web::Data<Config>, mission: web::Data<IntelMission>| async move {
                    browse::list_for_path(prefix, &config, &mission).await
                },
            ),
        );
    }
    for prefix in infra {
        config.route(
            &format!("/{prefix}/{{path:.+}}"),
            flutter_infra_intel(prefix),
        );
    }
    for prefix in ["flutter/download.flutter.io", "download.flutter.io"] {
        config.route(
            &format!("/{prefix}/{{path:.+}}"),
            on_demand_intel(
                |c| &c.download_flutter_io,
                "download.flutter.io",
                download_flutter_io_allow,
            ),
        );
    }
    config.route(
        "/flutter/dart-archive/{path:.+}",
        on_demand_intel(|c| &c.dart_archive, "dart-archive", dart_archive_allow),
    );
}

fn get_or_head() -> Route {
    web::route().guard(guard::Any(guard::Get()).or(guard::Head()))
}

fn slash_redirect(target: impl Into<String>) -> Route {
    let target = target.into();
    get_or_head().to(move || {
        let target = target.clone();
        async move {
            HttpResponse::MovedPermanently()
                .insert_header((header::LOCATION, target))
                .finish()
        }
    })
}

// Keep the legacy cache keys for distinct origins. Only aliases of the same
// upstream may share objects and prefetch results.
pub(crate) fn release_storage(endpoints: &Endpoints) -> &'static str {
    if endpoints.flutter_infra == endpoints.flutter_infra_release {
        "flutter_infra"
    } else {
        "flutter_infra_release"
    }
}

fn on_demand_intel(
    origin: fn(&Endpoints) -> &str,
    route: &'static str,
    allow: fn(&Config, &str) -> bool,
) -> Route {
    get_or_head().to(
        move |path: IntelPath,
              method: Method,
              uri: Uri,
              intel_mission: web::Data<IntelMission>,
              config: web::Data<Config>| async move {
            // IntelPath normalizes empty segments. Keep the directory marker for
            // both the cache decision and the upstream redirect.
            let mut path = path.to_string();
            if uri.path().ends_with('/') && !path.is_empty() {
                path.push('/');
            }
            simple_intel_response(
                SimpleRequest {
                    route,
                    origin: origin(&config.endpoints).to_owned(),
                    action: classify_with(allow)(&config, &path),
                    path,
                    method,
                    uri,
                },
                intel_mission,
                config,
            )
            .await
        },
    )
}

fn flutter_infra_intel(prefix: &'static str) -> Route {
    get_or_head().to(
        move |path: IntelPath,
              method: Method,
              uri: Uri,
              intel_mission: web::Data<IntelMission>,
              config: web::Data<Config>| async move {
            if uri.query().is_none() && uri.path().ends_with('/') {
                let dir = format!("{prefix}/{path}");
                return browse::list_for_path(dir.trim_end_matches('/'), &config, &intel_mission)
                    .await;
            }
            let endpoints = &config.endpoints;
            let (route, origin) = if prefix.ends_with("flutter_infra_release") {
                (release_storage(endpoints), &endpoints.flutter_infra_release)
            } else {
                ("flutter_infra", &endpoints.flutter_infra)
            };
            simple_intel_response(
                SimpleRequest {
                    route,
                    origin: origin.clone(),
                    action: classify_with(flutter_allow)(&config, &path),
                    path: path.to_string(),
                    method,
                    uri,
                },
                intel_mission,
                config,
            )
            .await
        },
    )
}

async fn flutter_index(req: HttpRequest, config: web::Data<Config>) -> HttpResponse {
    let base_url = config.base_url.trim_end_matches('/');
    let body = format!(
        "<!doctype html>\n\
         <meta charset=\"utf-8\">\n\
         <title>SJTUG Flutter Mirror</title>\n\
         <h1>SJTUG Flutter Mirror</h1>\n\
         <p>Set <code>export FLUTTER_STORAGE_BASE_URL=\"{base_url}/flutter\"</code>. \
         See <a href=\"https://help.mirrors.cernet.edu.cn/flutter/?mirror=SJTUG-Siyuan\">MirrorZ Flutter Help</a> for details.</p>\n\
         <ul>\n\
         <li><a href=\"/flutter/flutter_infra_release/\">flutter_infra_release/</a> (<a href=\"/flutter/flutter_infra_release/releases/stable/\">releases/stable/</a>)</li>\n\
         <li><a href=\"/flutter/flutter_infra/\">flutter_infra/</a> (legacy alias)</li>\n\
         <li><a href=\"/flutter/download.flutter.io/?mirror_intel_list\">download.flutter.io/</a> (Android Maven artifacts, cached on demand)</li>\n\
         <li><a href=\"/flutter/dart-archive/?mirror_intel_list\">dart-archive/</a> (Dart SDK releases, cached on demand)</li>\n\
         </ul>\n"
    );
    if req.method() == Method::HEAD {
        HttpResponse::Ok()
            .content_type("text/html; charset=utf-8")
            .insert_header((header::CONTENT_LENGTH, body.len()))
            .finish()
    } else {
        HttpResponse::Ok()
            .content_type("text/html; charset=utf-8")
            .body(body)
    }
}

/// Allow caching immutable Flutter Android Maven artifacts under `io/flutter/`.
///
/// Mutable Maven metadata (`maven-metadata.xml*`), `-SNAPSHOT` versions,
/// experimental artifacts, and non-Flutter Maven probes (e.g. `androidx/*`,
/// `com/*`) are redirected to upstream without polluting S3 or prefetch cache.
fn download_flutter_io_allow(_config: &Config, path: &str) -> bool {
    if !path.starts_with("io/flutter/")
        || path.starts_with("io/flutter/experimental/")
        || path.ends_with('/')
        || path.contains('%')
    {
        return false;
    }

    let segments: Vec<&str> = path.split('/').collect();
    // Minimum layout: io/flutter/<artifact>/<version>/<filename>
    if segments.len() < 5 {
        return false;
    }

    let filename = segments[segments.len() - 1];
    if filename.is_empty() || filename.starts_with("maven-metadata.xml") {
        return false;
    }

    if segments[2..segments.len() - 1]
        .iter()
        .any(|seg| seg.is_empty() || *seg == "latest" || seg.ends_with("-SNAPSHOT"))
    {
        return false;
    }

    MAVEN_IMMUTABLE_EXTS
        .iter()
        .any(|ext| filename.ends_with(ext))
}

/// Allow caching immutable versioned Dart SDK release artifacts under
/// `channels/{stable,beta,dev}/release/<version>/...` (excluding `latest/`).
fn dart_archive_allow(_config: &Config, path: &str) -> bool {
    if path.ends_with('/') {
        return false;
    }
    let segments: Vec<&str> = path.split('/').collect();
    // Layout: channels/<channel>/release/<version>/<file...>
    if segments.len() < 5 || segments[0] != "channels" || segments[2] != "release" {
        return false;
    }
    if !matches!(segments[1], "stable" | "beta" | "dev") {
        return false;
    }
    let version = segments[3];
    // Match numbered builds and stable, beta or dev versions, not moving aliases.
    static VERSION: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[0-9]+(?:\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9.-]+)?)?$").unwrap());
    if !VERSION.is_match(version) || path.contains('%') {
        return false;
    }
    !segments[4..]
        .iter()
        .any(|seg| seg.is_empty() || *seg == "latest")
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{App, http::StatusCode, test as actix_test};
    use httpmock::MockServer;
    use std::sync::Arc;
    use tokio::sync::mpsc::{Receiver, channel};

    use crate::common::{EndpointOverride, Metrics, S3Config, S3Health, Task};
    use crate::s3_cache::PrefetchCache;

    fn make_mission(config: &Config) -> (IntelMission, Receiver<Task>) {
        let (tx, rx) = channel(16);
        let client = reqwest::Client::new();
        (
            IntelMission {
                tx: Some(tx),
                client: client.clone(),
                prefetch_client: client,
                metrics: Arc::new(Metrics::default()),
                s3_health: S3Health::healthy(),
                s3_client: Arc::new(crate::storage::get_anonymous_s3_client(&config.s3)),
                prefetch_cache: Arc::new(PrefetchCache::new(std::time::Duration::from_secs(60))),
            },
            rx,
        )
    }

    #[test]
    fn download_flutter_io_classifier() {
        let cfg = Config::default();
        assert!(download_flutter_io_allow(
            &cfg,
            "io/flutter/flutter_embedding_release/1.0.0-e672b006cb34c921db85b8e2f482ed3144a4574b/flutter_embedding_release-1.0.0-e672b006cb34c921db85b8e2f482ed3144a4574b.pom"
        ));
        assert!(download_flutter_io_allow(
            &cfg,
            "io/flutter/arm64_v8a_release/1.0.0-e672b006cb34c921db85b8e2f482ed3144a4574b/arm64_v8a_release-1.0.0-e672b006cb34c921db85b8e2f482ed3144a4574b.jar.sha1"
        ));
        assert!(download_flutter_io_allow(
            &cfg,
            "io/flutter/x86_64_debug/1.0.0-abc/x86_64_debug-1.0.0-abc.module"
        ));
        assert!(!download_flutter_io_allow(
            &cfg,
            "io/flutter/arm64_v8a_release/maven-metadata.xml"
        ));
        assert!(!download_flutter_io_allow(
            &cfg,
            "io/flutter/arm64_v8a_release/1.0.0-abc/maven-metadata.xml.sha1"
        ));
        assert!(!download_flutter_io_allow(
            &cfg,
            "io/flutter/arm64_v8a_release/1.0.0-SNAPSHOT/arm64_v8a_release-1.0.0-SNAPSHOT.jar"
        ));
        assert!(!download_flutter_io_allow(
            &cfg,
            "io/flutter/experimental/foo/1.0.0/foo-1.0.0.jar"
        ));
        assert!(!download_flutter_io_allow(
            &cfg,
            "androidx/core/core/1.13.1/core-1.13.1.pom"
        ));
        assert!(!download_flutter_io_allow(
            &cfg,
            "com/google/guava/guava/33.0.0/guava-33.0.0.jar"
        ));
    }

    #[test]
    fn dart_archive_classifier() {
        let cfg = Config::default();
        assert!(dart_archive_allow(
            &cfg,
            "channels/stable/release/3.10.0/sdk/dartsdk-linux-x64-release.zip"
        ));
        assert!(dart_archive_allow(
            &cfg,
            "channels/stable/release/3.10.0/VERSION"
        ));
        assert!(dart_archive_allow(
            &cfg,
            "channels/beta/release/3.11.0-100.1.beta/sdk/dartsdk-macos-arm64-release.zip.sha256sum"
        ));
        assert!(!dart_archive_allow(
            &cfg,
            "channels/stable/release/current/VERSION"
        ));
        assert!(!dart_archive_allow(
            &cfg,
            "channels/stable/release/latest/VERSION"
        ));
        assert!(!dart_archive_allow(
            &cfg,
            "channels/stable/release/latest/sdk/dartsdk-linux-x64-release.zip"
        ));
        assert!(!dart_archive_allow(
            &cfg,
            "channels/main/release/3.10.0/VERSION"
        ));
        assert!(!dart_archive_allow(&cfg, "channels/stable/release/3.10.0/"));
    }

    #[test]
    fn browse_path_normalization() {
        let endpoints = Endpoints::default();
        let normalize_browse_path = |path| browse::normalize_browse_path(path, &endpoints);
        assert_eq!(
            normalize_browse_path("flutter/flutter_infra_release/releases/stable"),
            "flutter_infra/releases/stable"
        );
        assert_eq!(
            normalize_browse_path("flutter/flutter_infra"),
            "flutter_infra"
        );
        assert_eq!(
            normalize_browse_path("flutter_infra_release/releases/stable"),
            "flutter_infra/releases/stable"
        );
        assert_eq!(
            normalize_browse_path("flutter/download.flutter.io/io/flutter"),
            "download.flutter.io/io/flutter"
        );
        assert_eq!(
            normalize_browse_path("flutter/dart-archive/channels/stable"),
            "dart-archive/channels/stable"
        );
        assert_eq!(normalize_browse_path("anaconda/pkgs"), "anaconda/pkgs");
        let distinct = Endpoints {
            flutter_infra: "https://example.org/infra".into(),
            flutter_infra_release: "https://example.org/releases".into(),
            ..Default::default()
        };
        assert_eq!(
            browse::normalize_browse_path("flutter/flutter_infra_release/releases", &distinct),
            "flutter_infra_release/releases"
        );
        assert_eq!(
            browse::normalize_browse_path("flutter_infra_release", &distinct),
            "flutter_infra_release"
        );
    }

    #[actix_web::test]
    async fn on_demand_directories_redirect_without_probes_or_cache_fills() {
        let server = MockServer::start();
        let unexpected = server.mock(|_, then| {
            then.status(404);
        });
        let base = server.base_url();
        let config = Config {
            s3: S3Config {
                bucket: "bucket".into(),
                endpoint: base.clone(),
                website_endpoint: base.clone(),
                ..Default::default()
            },
            endpoints: Endpoints {
                download_flutter_io: format!("{base}/download.flutter.io"),
                dart_archive: format!("{base}/dart-archive"),
                ..Default::default()
            },
            ..Default::default()
        };
        let (mission, mut rx) = make_mission(&config);
        let app = actix_test::init_service(
            App::new()
                .app_data(web::Data::new(config))
                .app_data(web::Data::new(mission))
                .configure(configure_routes),
        )
        .await;
        for (uri, target) in [
            (
                "/flutter/dart-archive/channels/stable/release/3.10.0/sdk/",
                "/dart-archive/channels/stable/release/3.10.0/sdk/",
            ),
            (
                "/flutter/dart-archive/channels/stable/",
                "/dart-archive/channels/stable/",
            ),
            (
                "/flutter/download.flutter.io/io/flutter/a/1/a.jar/",
                "/download.flutter.io/io/flutter/a/1/a.jar/",
            ),
            (
                "/download.flutter.io/io/flutter/a/1/a.jar//",
                "/download.flutter.io/io/flutter/a/1/a.jar/",
            ),
            ("/flutter/dart-archive/a/../", "/dart-archive/"),
        ] {
            for (method, query, status) in [
                (Method::GET, "", 301),
                (Method::HEAD, "", 301),
                (Method::GET, "?x=1", 302),
            ] {
                let req = actix_test::TestRequest::default()
                    .method(method)
                    .uri(&format!("{uri}{query}"))
                    .to_request();
                let resp = actix_test::call_service(&app, req).await;
                assert_eq!(resp.status(), status, "{uri}{query}");
                assert_eq!(
                    resp.headers().get(header::LOCATION).unwrap(),
                    &format!("{base}{target}{query}")
                );
            }
        }
        unexpected.assert_calls(0);
        assert!(rx.try_recv().is_err());
    }

    #[actix_web::test]
    async fn distinct_sdk_origins_keep_their_legacy_cache_keys() {
        let s3 = MockServer::start();
        let config = Config {
            s3: S3Config {
                bucket: "bucket".into(),
                endpoint: s3.base_url(),
                website_endpoint: s3.base_url(),
                ..Default::default()
            },
            endpoints: Endpoints {
                flutter_infra: format!("{}/infra", s3.base_url()),
                flutter_infra_release: format!("{}/release", s3.base_url()),
                ..Default::default()
            },
            ..Default::default()
        };
        let (mission, _rx) = make_mission(&config);
        let app = actix_test::init_service(
            App::new()
                .app_data(web::Data::new(config))
                .app_data(web::Data::new(mission))
                .configure(crate::repos::configure_repo_routes),
        )
        .await;
        for storage in ["flutter_infra", "flutter_infra_release"] {
            let key = format!("/bucket/{storage}/releases/sdk.zip");
            s3.mock(|when, then| {
                when.path(&key);
                then.status(200).body("sdk");
            });
            for prefix in ["", "flutter/"] {
                let req = actix_test::TestRequest::get()
                    .uri(&format!("/{prefix}{storage}/releases/sdk.zip"))
                    .to_request();
                let resp = actix_test::call_service(&app, req).await;
                assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
                assert_eq!(
                    resp.headers().get(header::LOCATION).unwrap(),
                    &format!("{}{key}", s3.base_url())
                );
            }
        }
    }

    #[actix_web::test]
    async fn unified_flutter_routes_and_ondemand_caching() {
        let s3_mock = MockServer::start();
        let origin_mock = MockServer::start();

        // Cached Flutter SDK tarball in S3 under `flutter_infra/`
        let sdk_rel = "releases/stable/linux/flutter_linux_3.50.1-stable.tar.xz";
        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path(format!("/bucket/flutter_infra/{sdk_rel}"));
            then.status(200);
        });
        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path(format!("/bucket/flutter_infra/{sdk_rel}"));
            then.status(200).body("sdk-payload");
        });

        // Directory listing HTML in S3 under `flutter_infra/releases/stable/mirror_clone_list.html`
        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/bucket/flutter_infra/releases/stable/mirror_clone_list.html");
            then.status(200).body("<html>listing</html>");
        });

        // No mirror-clone HTML: dynamic links must retain the public /flutter/ prefix.
        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/bucket/dart-archive/mirror_clone_list.html");
            then.status(404);
        });
        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::GET).query_param("prefix", "dart-archive/");
            then.status(200).body("<ListBucketResult><CommonPrefixes><Prefix>dart-archive/channels/</Prefix></CommonPrefixes></ListBucketResult>");
        });

        // download.flutter.io S3 miss -> upstream HEAD hit -> 302 + enqueue cache task
        let maven_rel = "io/flutter/arm64_v8a_release/1.0.0-abc/arm64_v8a_release-1.0.0-abc.jar";
        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path(format!("/bucket/download.flutter.io/{maven_rel}"));
            then.status(404);
        });
        origin_mock.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path(format!("/gcs/download.flutter.io/{maven_rel}"));
            then.status(200);
        });

        // dart-archive S3 miss -> upstream HEAD hit -> 302 + enqueue cache task
        let dart_rel = "channels/stable/release/3.10.0/sdk/dartsdk-linux-x64-release.zip";
        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path(format!("/bucket/dart-archive/{dart_rel}"));
            then.status(404);
        });
        origin_mock.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path(format!("/gcs/dart-archive/{dart_rel}"));
            then.status(200);
        });

        let cn_base = format!("{}/cn", origin_mock.base_url());
        let gcs_base = format!("{}/gcs", origin_mock.base_url());

        let config = Config {
            base_url: "https://mirror.sjtu.edu.cn".into(),
            direct_stream_size_kb: 0,
            s3: S3Config {
                bucket: "bucket".into(),
                endpoint: s3_mock.base_url(),
                website_endpoint: s3_mock.base_url(),
                ..Default::default()
            },
            endpoints: Endpoints {
                flutter_infra: format!("{cn_base}/flutter_infra_release"),
                flutter_infra_release: format!("{cn_base}/flutter_infra_release"),
                download_flutter_io: format!("{cn_base}/download.flutter.io"),
                dart_archive: format!("{cn_base}/dart-archive"),
                overrides: vec![EndpointOverride {
                    name: "flutter".into(),
                    pattern: format!("{cn_base}/"),
                    replace: format!("{gcs_base}/"),
                }],
                ..Default::default()
            },
            ..Default::default()
        };

        let (mission, mut rx) = make_mission(&config);
        let app = actix_test::init_service(
            App::new()
                .app_data(web::Data::new(config.clone()))
                .app_data(web::Data::new(mission))
                .route(
                    "/{path:.*}",
                    web::get()
                        .guard(guard::fn_guard(|ctx| {
                            ctx.head().uri.query() == Some("mirror_intel_list")
                        }))
                        .to(browse::list),
                )
                .configure(configure_routes),
        )
        .await;

        // 1. /flutter/ landing page
        let req = actix_test::TestRequest::get().uri("/flutter/").to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let req = actix_test::TestRequest::get()
            .uri("/flutter/dart-archive")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            "/flutter/dart-archive/"
        );
        let req = actix_test::TestRequest::get()
            .uri("/flutter/dart-archive/")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = actix_test::read_body(resp).await;
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains(r#"href="/flutter/dart-archive/channels/?mirror_intel_list""#)
        );

        // 2. Direct /flutter/flutter_infra_release/... hits S3 `flutter_infra/` in a single 301
        let req = actix_test::TestRequest::get()
            .uri(&format!("/flutter/flutter_infra_release/{sdk_rel}"))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            &format!("{}/bucket/flutter_infra/{sdk_rel}", s3_mock.base_url())
        );

        // 3. Legacy /flutter_infra_release/... also hits S3 `flutter_infra/` directly
        let req = actix_test::TestRequest::get()
            .uri(&format!("/flutter_infra_release/{sdk_rel}"))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            &format!("{}/bucket/flutter_infra/{sdk_rel}", s3_mock.base_url())
        );

        // 4. releases_linux.json redirects straight to upstream CN endpoint
        let req = actix_test::TestRequest::get()
            .uri("/flutter/flutter_infra_release/releases/releases_linux.json")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            &format!("{cn_base}/flutter_infra_release/releases/releases_linux.json")
        );

        // 5. Trailing-slash directory listing works with and without `?mirror_intel_list`
        for uri in [
            "/flutter/flutter_infra_release/releases/stable/",
            "/flutter/flutter_infra_release/releases/stable/?mirror_intel_list",
        ] {
            let req = actix_test::TestRequest::get().uri(uri).to_request();
            let resp = actix_test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY, "uri={uri}");
            assert_eq!(
                resp.headers().get(header::LOCATION).unwrap(),
                &format!(
                    "{}/bucket/flutter_infra/releases/stable/mirror_clone_list.html",
                    s3_mock.base_url()
                )
            );
        }

        // 6. /flutter/download.flutter.io/... caches on demand (302 to CN + enqueues Task)
        let req = actix_test::TestRequest::get()
            .uri(&format!("/flutter/download.flutter.io/{maven_rel}"))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            &format!("{cn_base}/download.flutter.io/{maven_rel}")
        );
        let task = rx.try_recv().expect("expected cached task to be enqueued");
        assert_eq!(task.storage, "download.flutter.io");
        assert_eq!(task.path, maven_rel);

        // 7. Mutable maven-metadata.xml redirects without enqueueing
        let req = actix_test::TestRequest::get()
            .uri("/flutter/download.flutter.io/io/flutter/arm64_v8a_release/maven-metadata.xml")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert!(rx.try_recv().is_err());

        // 8. /flutter/dart-archive/... caches versioned releases on demand
        let req = actix_test::TestRequest::get()
            .uri(&format!("/flutter/dart-archive/{dart_rel}"))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            &format!("{cn_base}/dart-archive/{dart_rel}")
        );
        let task = rx.try_recv().expect("expected cached task to be enqueued");
        assert_eq!(task.storage, "dart-archive");
        assert_eq!(task.path, dart_rel);

        // 9. /flutter/dart-archive/.../latest/VERSION redirects without caching
        let req = actix_test::TestRequest::get()
            .uri("/flutter/dart-archive/channels/stable/release/latest/VERSION")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert!(rx.try_recv().is_err());
    }
}
