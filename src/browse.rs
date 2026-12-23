//! S3 index page.

use std::borrow::Cow;
use std::time::Duration;

use actix_web::http::header::ContentType;
use actix_web::{HttpResponse, web};

use crate::common::{Config, Endpoints, IntelMission, IntelResponse, Redirect};
use crate::intel_path::IntelPath;
use crate::{Error, Result};

/// Generate a row for given s3 key.
fn generate_url(
    key: &str,
    last_modified: &str,
    size: i64,
    prefix: &str,
    public_path: &str,
) -> String {
    let show_key = key.strip_prefix(prefix).unwrap_or(key);
    let href = if public_path.is_empty() {
        format!("/{}", show_key.trim_start_matches(['/', '\\']))
    } else {
        format!("/{public_path}/{show_key}")
    };
    let query = if key.ends_with('/') {
        "?mirror_intel_list"
    } else {
        ""
    };
    format!(
        r#"<tr>
            <td><a href="{href}{query}">{show_key}</a></td>
            <td>{last_modified}</td>
            <td>{size}</td>
        </tr>"#,
    )
}

/// Map route aliases onto their backing S3 prefix for directory listing.
pub(crate) fn normalize_browse_path<'a>(path: &'a str, endpoints: &Endpoints) -> Cow<'a, str> {
    let release = crate::flutter::release_storage(endpoints);
    let aliases = &[
        ("flutter/flutter_infra_release", release),
        ("flutter/flutter_infra", "flutter_infra"),
        ("flutter_infra_release", release),
        ("flutter/download.flutter.io", "download.flutter.io"),
        ("flutter/dart-archive", "dart-archive"),
    ];

    for &(prefix, target) in aliases {
        if path == prefix {
            return Cow::Borrowed(target);
        }
        if let Some(rest) = path.strip_prefix(prefix).and_then(|r| r.strip_prefix('/')) {
            return Cow::Owned(format!("{target}/{rest}"));
        }
    }

    Cow::Borrowed(path)
}

/// Directory index page for a given path.
pub async fn list(
    path: IntelPath,
    config: web::Data<Config>,
    intel_mission: web::Data<IntelMission>,
) -> Result<IntelResponse> {
    list_for_path(&path, &config, &intel_mission).await
}

/// Directory index page for a raw path (normalized to its S3 prefix).
pub(crate) async fn list_for_path(
    raw_path: &str,
    config: &Config,
    intel_mission: &IntelMission,
) -> Result<IntelResponse> {
    let normalized = normalize_browse_path(raw_path, &config.endpoints);
    let path_slash = format!("{}/", normalized);
    let real_endpoint = format!(
        "{}/{}/{}",
        config.s3.website_endpoint, config.s3.bucket, path_slash
    );
    let mirror_clone_list = "mirror_clone_list.html";

    // First, check if there is mirror-clone index.
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        intel_mission
            .s3_client
            .get_object()
            .bucket(config.s3.bucket.clone())
            .key(format!("{}{}", path_slash, mirror_clone_list))
            .send(),
    )
    .await
    .map_err(|_| Error::Timeout)?;

    if result.is_ok() {
        return Ok(Redirect::Permanent(format!("{}{}", real_endpoint, mirror_clone_list)).into());
    }

    // Otherwise, generate a dynamic index.
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        intel_mission
            .s3_client
            .list_objects()
            .bucket(config.s3.bucket.clone())
            .prefix(path_slash.clone())
            .delimiter("/".to_string())
            .max_keys(100)
            .send(),
    )
    .await
    .map_err(|_| Error::Timeout)??;

    let mut body = r#"<tr>
            <td><a href="..?mirror_intel_list">..</a></td>
            <td></td>
        </tr>"#
        .to_string();

    if let Some(common_prefixes) = result.common_prefixes {
        let content = common_prefixes
            .into_iter()
            .filter_map(|x| x.prefix)
            .map(|x| generate_url(&x, "", 0, &path_slash, raw_path))
            .collect::<Vec<_>>()
            .join("\n");

        body += &content;
    }

    if let Some(contents) = result.contents {
        let content = contents
            .into_iter()
            .filter_map(|x| {
                x.key.as_ref().and_then(|key| {
                    if key == &path_slash {
                        None
                    } else {
                        x.last_modified.as_ref().and_then(|last_modified| {
                            x.size.as_ref().map(|size| {
                                generate_url(
                                    key,
                                    last_modified.as_nanos().to_string().as_str(),
                                    *size,
                                    &path_slash,
                                    raw_path,
                                )
                            })
                        })
                    }
                })
            })
            .collect::<Vec<_>>()
            .join("\n");

        body += &content;
    };

    let body = format!(
        r#"
            <html>
                <head>
                    <meta charset="utf-8">
                    <meta name="viewport" content="width=device-width, initial-scale=1">
                    <title>Index of {}</title>
                    <link href="https://cdn.bootcdn.net/ajax/libs/twitter-bootstrap/4.5.3/css/bootstrap.min.css" rel="stylesheet">
                </head>
                <body>
                    <div class="container">
                        <h1>Index</h1>
                        <table class="table table-sm table-borderless">
                            <thead>
                                <tr>
                                    <th scope="col">Key</th>
                                    <th scope="col">Last Modified</th>
                                    <th scope="col">Size</th>
                                </tr>
                            </thead>
                            <tbody>
                            {}
                            </tbody>
                        </table>
                        <p class="mt-3 small">This page shows cached objects on s3 backend. If an object doesn't show up here, it
                        may still be accessible with the help of our smart cache proxy mirror-intel. On the other hand,
                        if an object is cached, it doesn't necessarily mean that it will be directly served to user.
                        Object serving still subjects to cache rules.</p>
                        <p class="mt-3 small">Maximum keys: {}</p>
                        <p class="mt-3 small text-muted">Generated by mirror-intel from <a href="{}">{}</a></p>
                    </div>
                </body>
            </html>
        "#,
        path_slash,
        body,
        result.max_keys.unwrap_or(0),
        real_endpoint,
        real_endpoint
    );

    Ok(HttpResponse::Ok()
        .content_type(ContentType::html())
        .body(body)
        .into())
}

#[cfg(test)]
mod tests {
    use super::generate_url;

    #[test]
    fn root_links_have_one_leading_slash() {
        let file = generate_url("/file.zip", "", 1, "/", "");
        assert!(file.contains(r#"href="/file.zip">file.zip</a>"#));
        let dir = generate_url("/repo/", "", 0, "/", "");
        assert!(dir.contains(r#"href="/repo/?mirror_intel_list">repo/</a>"#));
        let extra_slash = generate_url("//repo/", "", 0, "/", "");
        assert!(extra_slash.contains(r#"href="/repo/?mirror_intel_list""#));
    }

    #[test]
    fn nested_links_preserve_the_public_directory() {
        for public in ["dart-archive", "flutter/dart-archive"] {
            let dir = generate_url("dart-archive/channels/", "", 0, "dart-archive/", public);
            assert!(dir.contains(&format!(
                r#"href="/{public}/channels/?mirror_intel_list">channels/</a>"#
            )));
        }
    }
}
