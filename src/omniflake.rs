//! Omniflake tarball mirror endpoints.
//!
//! Serves:
//! - `/omniflake/` — minimal landing page linking `ALL.txt` and `flake.tar.gz`.
//! - `/omniflake/ALL.txt` — canonical newline-separated `owner/repo` whitelist.
//! - `/omniflake/flake.tar.gz` — latest deterministic patched omniflake tarball
//!   with `Link: <{base_url}/omniflake/releases/{filename}>; rel="immutable"` so
//!   Nix locks the immutable release URL in `flake.lock`.
//! - `/omniflake/releases/{filename}` — immutable release snapshots.
//! - `/omniflake/tarballs/{owner}/{repo}/{rev}.tar.gz` — allowlisted GitHub
//!   tarballs cached in S3 and fetched from `codeload.github.com` on miss.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, RwLock};
use std::time::SystemTime;

use actix_web::http::{Method, Uri, header};
use actix_web::{HttpRequest, HttpResponse, guard, web};
use tracing::warn;

use crate::common::{Config, IntelMission, IntelResponse, OmniflakeConfig};
use crate::error::Result;
use crate::repos::{RouteAction, SimpleRequest, serve_local_file, simple_intel_response};

struct CachedFileAllowlist {
    mtime: Option<SystemTime>,
    len: u64,
    repos: HashSet<String>,
}

static FILE_ALLOWLIST_CACHE: LazyLock<RwLock<HashMap<PathBuf, CachedFileAllowlist>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

pub fn configure_routes(config: &mut web::ServiceConfig) {
    config
        .route(
            "/omniflake",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(omniflake_redirect),
        )
        .route(
            "/omniflake/",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(omniflake_index),
        )
        .route(
            "/omniflake/ALL.txt",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(omniflake_all_txt),
        )
        .route(
            "/omniflake/flake.tar.gz",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(omniflake_latest_tarball),
        )
        .route(
            "/omniflake/releases/{filename}",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(omniflake_release_tarball),
        )
        .route(
            "/omniflake/tarballs/{path:.+}",
            web::route()
                .guard(guard::Any(guard::Get()).or(guard::Head()))
                .to(omniflake_tarball),
        );
}

fn is_valid_github_ident(ident: &str) -> bool {
    !ident.is_empty()
        && ident != "."
        && ident != ".."
        && ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn is_valid_git_rev(rev: &str) -> bool {
    rev.len() == 40
        && rev
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn repo_key(owner: &str, repo: &str) -> String {
    let mut key = format!("{owner}/{repo}");
    key.make_ascii_lowercase();
    key
}

fn normalize_repo_entry(line: &str) -> Option<String> {
    let trimmed = line.split('#').next().unwrap_or("").trim();
    if trimmed.is_empty() {
        return None;
    }
    let trimmed = trimmed.trim_end_matches('/');
    let (owner, repo) = trimmed.split_once('/')?;
    if repo.contains('/') || !is_valid_github_ident(owner) || !is_valid_github_ident(repo) {
        return None;
    }
    Some(repo_key(owner, repo))
}

/// Parse `{owner}/{repo}/{rev}.tar.gz` into `(owner, repo, rev)`.
fn parse_omniflake_tarball_path(path: &str) -> Option<(&str, &str, &str)> {
    let mut parts = path.split('/');
    let owner = parts.next()?;
    let repo = parts.next()?;
    let file = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let rev = file.strip_suffix(".tar.gz")?;
    if !is_valid_github_ident(owner) || !is_valid_github_ident(repo) || !is_valid_git_rev(rev) {
        return None;
    }
    Some((owner, repo, rev))
}

fn is_safe_release_filename(filename: &str) -> bool {
    filename.starts_with("omniflake-")
        && filename.ends_with(".tar.gz")
        && !filename.contains("..")
        && filename
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

async fn file_allows(path: &Path, needle: &str) -> bool {
    let Ok(meta) = tokio::fs::metadata(path).await else {
        return false;
    };
    let mtime = meta.modified().ok();
    let len = meta.len();

    if let Ok(guard) = FILE_ALLOWLIST_CACHE.read()
        && let Some(cached) = guard.get(path)
        && mtime.is_some()
        && cached.mtime == mtime
        && cached.len == len
    {
        return cached.repos.contains(needle);
    }

    let content = match tokio::fs::read_to_string(path).await {
        Ok(c) => c,
        Err(err) => {
            warn!(?path, ?err, "failed to read omniflake allow_file");
            return false;
        }
    };
    let repos: HashSet<String> = content.lines().filter_map(normalize_repo_entry).collect();

    let allowed = repos.contains(needle);
    if let Ok(mut guard) = FILE_ALLOWLIST_CACHE.write() {
        guard.insert(
            path.to_path_buf(),
            CachedFileAllowlist { mtime, len, repos },
        );
    }
    allowed
}

async fn allowed_repo_key(cfg: &OmniflakeConfig, owner: &str, repo: &str) -> Option<String> {
    let key = repo_key(owner, repo);
    if cfg
        .allow
        .iter()
        .filter_map(|s| normalize_repo_entry(s))
        .any(|allowed| allowed == key)
    {
        return Some(key);
    }
    let path = cfg.allow_file.as_ref()?;
    file_allows(path, &key).await.then_some(key)
}

fn insert_cache_control(resp: &mut HttpResponse, value: &'static str) {
    if resp.status().is_success() {
        resp.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static(value),
        );
    }
}

fn landing_enabled(config: &Config) -> bool {
    config.endpoints.omniflake_local_path.is_some() || config.omniflake.allow_file.is_some()
}

async fn omniflake_redirect(config: web::Data<Config>) -> HttpResponse {
    if !landing_enabled(&config) {
        return HttpResponse::NotFound().finish();
    }
    HttpResponse::MovedPermanently()
        .insert_header((header::LOCATION, "/omniflake/"))
        .finish()
}

async fn omniflake_index(req: HttpRequest, config: web::Data<Config>) -> HttpResponse {
    if !landing_enabled(&config) {
        return HttpResponse::NotFound().finish();
    }
    let mut body = String::from(
        r#"<!doctype html><meta charset="utf-8"><title>Omniflake mirror</title>
        <h1>Omniflake mirror</h1><p><a href="/omniflake/ALL.txt">ALL.txt</a> (owner/repo list)</p>"#,
    );
    if config.endpoints.omniflake_local_path.is_some() {
        let base_url = config.base_url.trim_end_matches('/');
        body.push_str(&format!(
            r#"<p><a href="/omniflake/flake.tar.gz">Latest patched flake</a> (links to an immutable release)</p>
            <pre>inputs.omniflake.url = "{base_url}/omniflake/flake.tar.gz";</pre>"#,
        ));
    }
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

async fn omniflake_all_txt(req: HttpRequest, config: web::Data<Config>) -> HttpResponse {
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Some(ref local_root) = config.endpoints.omniflake_local_path {
        candidates.push(local_root.join("ALL.txt"));
    }
    if let Some(ref allow_file) = config.omniflake.allow_file {
        candidates.push(allow_file.clone());
    }

    for candidate in candidates {
        if let Some(mut resp) = serve_local_file(&candidate, &req).await {
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            insert_cache_control(&mut resp, "public, max-age=300");
            return resp;
        }
    }
    HttpResponse::NotFound().finish()
}

async fn omniflake_latest_tarball(req: HttpRequest, config: web::Data<Config>) -> HttpResponse {
    let Some(ref local_root) = config.endpoints.omniflake_local_path else {
        return HttpResponse::NotFound().finish();
    };
    let latest_path = local_root.join("latest.txt");
    let raw = match tokio::fs::read_to_string(&latest_path).await {
        Ok(s) => s,
        Err(_) => return HttpResponse::NotFound().finish(),
    };
    let filename = raw.trim();
    if !is_safe_release_filename(filename) {
        warn!(%filename, "unsafe filename in omniflake latest.txt");
        return HttpResponse::InternalServerError().finish();
    }

    let release_path = local_root.join("releases").join(filename);
    let Some(mut resp) = serve_local_file(&release_path, &req).await else {
        return HttpResponse::NotFound().finish();
    };

    let immutable_url = format!(
        "{}/omniflake/releases/{filename}",
        config.base_url.trim_end_matches('/')
    );
    if let Ok(link_val) =
        header::HeaderValue::from_str(&format!("<{immutable_url}>; rel=\"immutable\""))
    {
        resp.headers_mut().insert(header::LINK, link_val);
    }
    insert_cache_control(&mut resp, "public, max-age=60");
    resp
}

async fn omniflake_release_tarball(
    req: HttpRequest,
    filename: web::Path<String>,
    config: web::Data<Config>,
) -> HttpResponse {
    let filename = filename.into_inner();
    if !is_safe_release_filename(&filename) {
        return HttpResponse::NotFound().finish();
    }
    let Some(ref local_root) = config.endpoints.omniflake_local_path else {
        return HttpResponse::NotFound().finish();
    };
    let release_path = local_root.join("releases").join(&filename);
    let Some(mut resp) = serve_local_file(&release_path, &req).await else {
        return HttpResponse::NotFound().finish();
    };
    insert_cache_control(&mut resp, "public, max-age=31536000, immutable");
    resp
}

async fn omniflake_tarball(
    path: web::Path<String>,
    method: Method,
    uri: Uri,
    intel_mission: web::Data<IntelMission>,
    config: web::Data<Config>,
) -> Result<IntelResponse> {
    let Some((owner, repo, rev)) = parse_omniflake_tarball_path(&path) else {
        return Ok(HttpResponse::NotFound().finish().into());
    };
    let Some(repo_key) = allowed_repo_key(&config.omniflake, owner, repo).await else {
        return Ok(HttpResponse::NotFound().finish().into());
    };

    let upstream_path = format!("{repo_key}/legacy.tar.gz/{rev}");
    simple_intel_response(
        SimpleRequest {
            route: "omniflake/tarballs",
            origin: config.endpoints.omniflake.clone(),
            path: upstream_path,
            action: RouteAction::Cache,
            method,
            uri,
        },
        intel_mission,
        config,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{App, test as actix_test};
    use httpmock::MockServer;
    use std::sync::Arc;

    use crate::common::{Metrics, S3Health, Task};
    use crate::s3_cache::PrefetchCache;

    fn make_mission(config: &Config, tx: tokio::sync::mpsc::Sender<Task>) -> IntelMission {
        let client = reqwest::Client::new();
        IntelMission {
            tx: Some(tx),
            client: client.clone(),
            prefetch_client: client,
            metrics: Arc::new(Metrics::default()),
            s3_health: S3Health::healthy(),
            s3_client: Arc::new(crate::storage::get_anonymous_s3_client(&config.s3)),
            prefetch_cache: Arc::new(PrefetchCache::new(std::time::Duration::from_secs(60))),
        }
    }

    #[test]
    fn parses_tarball_paths_strictly() {
        let rev = "da67096a3b9bf56a91d16901293e51ba5b49a27e";
        assert_eq!(
            parse_omniflake_tarball_path(&format!("nix-systems/default/{rev}.tar.gz")),
            Some(("nix-systems", "default", rev))
        );
        assert_eq!(
            parse_omniflake_tarball_path(&format!("NixOS/nixpkgs/{rev}.tar.gz")),
            Some(("NixOS", "nixpkgs", rev))
        );
        // Reject uppercase hex, short rev, traversal, wrong suffix, extra segments.
        assert_eq!(
            parse_omniflake_tarball_path(
                "nix-systems/default/DA67096A3B9BF56A91D16901293E51BA5B49A27E.tar.gz"
            ),
            None
        );
        assert_eq!(
            parse_omniflake_tarball_path("nix-systems/default/main.tar.gz"),
            None
        );
        assert_eq!(
            parse_omniflake_tarball_path(&format!("../etc/passwd/{rev}.tar.gz")),
            None
        );
        assert_eq!(
            parse_omniflake_tarball_path(&format!("nix-systems/default/{rev}.zip")),
            None
        );
    }

    #[tokio::test]
    async fn allowlist_file_case_insensitive_and_comments() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("ALL.txt");
        std::fs::write(&file, "# comment\n\nNixOS/nixpkgs\nniri-wm/niri # inline\n").unwrap();

        let cfg = OmniflakeConfig {
            allow: vec!["Mic92/sops-nix".into()],
            allow_file: Some(file.clone()),
        };
        assert!(allowed_repo_key(&cfg, "nixos", "NIXPKGS").await.is_some());
        assert!(allowed_repo_key(&cfg, "niri-wm", "niri").await.is_some());
        assert!(allowed_repo_key(&cfg, "mic92", "sops-nix").await.is_some());
        assert!(allowed_repo_key(&cfg, "evil", "repo").await.is_none());

        std::fs::write(&file, "other/repo\n").unwrap();
        assert!(allowed_repo_key(&cfg, "nixos", "nixpkgs").await.is_none());
        assert!(allowed_repo_key(&cfg, "other", "repo").await.is_some());
        std::fs::remove_file(file).unwrap();
        assert!(allowed_repo_key(&cfg, "other", "repo").await.is_none());
        assert!(allowed_repo_key(&cfg, "mic92", "sops-nix").await.is_some());
    }

    #[actix_web::test]
    async fn landing_redirect_and_index_share_availability() {
        for (local, file, enabled) in [
            (true, false, true),
            (false, true, true),
            (false, false, false),
        ] {
            let mut config = Config::default();
            config.endpoints.omniflake_local_path = local.then(|| PathBuf::from("releases"));
            config.omniflake.allow_file = file.then(|| PathBuf::from("allow.txt"));
            // Inline tarball permissions alone do not enable the landing page.
            config.omniflake.allow = vec!["NixOS/nixpkgs".into()];
            let app = actix_test::init_service(
                App::new()
                    .app_data(web::Data::new(config))
                    .configure(configure_routes),
            )
            .await;
            for method in [Method::GET, Method::HEAD] {
                for path in ["/omniflake", "/omniflake/"] {
                    let req = actix_test::TestRequest::default()
                        .method(method.clone())
                        .uri(path)
                        .to_request();
                    let resp = actix_test::call_service(&app, req).await;
                    if !enabled {
                        assert_eq!(resp.status(), 404);
                    } else if path.ends_with('/') {
                        assert_eq!(resp.status(), 200);
                    } else {
                        assert_eq!(resp.status(), 301);
                        assert_eq!(resp.headers().get(header::LOCATION).unwrap(), "/omniflake/");
                    }
                }
            }
        }
    }

    #[actix_web::test]
    async fn all_txt_falls_back_to_public_allow_file() {
        let dir = tempfile::tempdir().unwrap();
        let allow_file = dir.path().join("allow.txt");
        let contents = b"# Public list\nNixOS/nixpkgs\n";
        std::fs::write(&allow_file, contents).unwrap();
        let mut config = Config::default();
        config.endpoints.omniflake_local_path = Some(dir.path().to_owned());
        config.omniflake.allow_file = Some(allow_file);
        let app = actix_test::init_service(
            App::new()
                .app_data(web::Data::new(config))
                .configure(configure_routes),
        )
        .await;
        let req = actix_test::TestRequest::get()
            .uri("/omniflake/ALL.txt")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(actix_test::read_body(resp).await.as_ref(), contents);
    }

    #[actix_web::test]
    async fn serves_all_txt_immutable_flake_and_allowlisted_tarballs() {
        let s3_mock = MockServer::start();
        let codeload_mock = MockServer::start();
        let rev = "da67096a3b9bf56a91d16901293e51ba5b49a27e";
        let release_name = "omniflake-bc9a1a3ddc3a-1234abcd.tar.gz";

        s3_mock.mock(|when, then| {
            when.method(httpmock::Method::HEAD).path(format!(
                "/bucket/omniflake/tarballs/nix-systems/default/legacy.tar.gz/{rev}"
            ));
            then.status(404);
        });

        let probe = codeload_mock.mock(|when, then| {
            when.method(httpmock::Method::HEAD)
                .path(format!("/nix-systems/default/legacy.tar.gz/{rev}"));
            then.status(200);
        });

        let dir = tempfile::tempdir().unwrap();
        let releases_dir = dir.path().join("releases");
        std::fs::create_dir_all(&releases_dir).unwrap();
        std::fs::write(
            dir.path().join("ALL.txt"),
            "nix-systems/default\nniri-wm/niri\n",
        )
        .unwrap();
        std::fs::write(releases_dir.join(release_name), b"fake-tar-gz-bytes").unwrap();
        std::fs::write(dir.path().join("latest.txt"), format!("{release_name}\n")).unwrap();

        let config = Config {
            base_url: "https://mirror.sjtu.edu.cn".into(),
            s3: crate::common::S3Config {
                bucket: "bucket".into(),
                endpoint: s3_mock.base_url(),
                website_endpoint: s3_mock.base_url(),
                ..Default::default()
            },
            endpoints: crate::common::Endpoints {
                omniflake: codeload_mock.base_url(),
                omniflake_local_path: Some(dir.path().to_path_buf()),
                ..Default::default()
            },
            omniflake: OmniflakeConfig {
                allow: vec![],
                allow_file: Some(dir.path().join("ALL.txt")),
            },
            ..Default::default()
        };

        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let mission = make_mission(&config, tx);
        let app = actix_test::init_service(
            App::new()
                .app_data(web::Data::new(config))
                .app_data(web::Data::new(mission))
                .configure(configure_routes),
        )
        .await;

        // 1. ALL.txt
        let req = actix_test::TestRequest::get()
            .uri("/omniflake/ALL.txt")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/plain; charset=utf-8"
        );
        let body = actix_test::read_body(resp).await;
        assert_eq!(body.as_ref(), b"nix-systems/default\nniri-wm/niri\n");

        // 2. flake.tar.gz sends Link: rel="immutable"
        let req = actix_test::TestRequest::get()
            .uri("/omniflake/flake.tar.gz")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get(header::LINK).unwrap(),
            &format!(
                "<https://mirror.sjtu.edu.cn/omniflake/releases/{release_name}>; rel=\"immutable\""
            )
        );
        let body = actix_test::read_body(resp).await;
        assert_eq!(body.as_ref(), b"fake-tar-gz-bytes");

        // 3. immutable release tarball has immutable Cache-Control
        let req = actix_test::TestRequest::get()
            .uri(&format!("/omniflake/releases/{release_name}"))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=31536000, immutable"
        );

        let req = actix_test::TestRequest::default()
            .method(Method::HEAD)
            .uri("/omniflake/flake.tar.gz")
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), 200);
        assert!(resp.headers().contains_key(header::LINK));

        let req = actix_test::TestRequest::get()
            .uri(&format!("/omniflake/releases/{release_name}"))
            .insert_header((header::RANGE, "bytes=0-3"))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), 206);
        assert_eq!(actix_test::read_body(resp).await.as_ref(), b"fake");

        std::fs::write(dir.path().join("latest.txt"), "omniflake-../bad.tar.gz").unwrap();
        let req = actix_test::TestRequest::get()
            .uri("/omniflake/flake.tar.gz")
            .to_request();
        assert_eq!(actix_test::call_service(&app, req).await.status(), 500);

        // 4. Both spellings share a prefetch entry, redirect and queued cache identity.
        let path = format!("nix-systems/default/legacy.tar.gz/{rev}");
        let location = format!("{}/{path}", codeload_mock.base_url());
        for repo in ["Nix-Systems/DeFault", "nix-systems/default"] {
            let req = actix_test::TestRequest::get()
                .uri(&format!("/omniflake/tarballs/{repo}/{rev}.tar.gz"))
                .to_request();
            let resp = actix_test::call_service(&app, req).await;
            assert_eq!(resp.status(), 302);
            assert_eq!(resp.headers().get(header::LOCATION).unwrap(), &location);
            let task = rx.try_recv().unwrap();
            assert_eq!(task.path, path);
            assert_eq!(task.s3_key().unwrap(), format!("omniflake/tarballs/{path}"));
            assert_eq!(task.upstream_url().as_str(), location);
        }
        probe.assert_calls(1);

        // 5. non-whitelisted repo returns 404
        let req = actix_test::TestRequest::get()
            .uri(&format!("/omniflake/tarballs/unlisted/repo/{rev}.tar.gz"))
            .to_request();
        let resp = actix_test::call_service(&app, req).await;
        assert_eq!(resp.status(), 404);
    }
}
