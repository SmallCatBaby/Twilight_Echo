//! Credential-free cover grants share the public-address transport and CDN headers with the media player.
use super::{checked_url, origin_hint, parse};
use crate::{
    ProxyAwareHttpClient,
    error::{PluginError, Result},
    proxy::MediaRoute,
};
use url::Url;

pub const MAX_IMAGE_BYTES: usize = 25 * 1024 * 1024;
pub struct ImageResponse {
    pub bytes: Vec<u8>,
    pub mime: String,
    pub cacheable: bool,
}
pub fn cover_origin(raw: &str) -> Option<Url> {
    if raw.len() > 16_384 {
        return None;
    }
    let mut url = parse(raw)?;
    url.set_fragment(None);
    Some(url)
}
fn invalid(reason: &str) -> PluginError {
    PluginError::Network(format!("封面加载失败：{reason}"))
}
/// Formats to ask for first when fetching artwork. JPEG/PNG are preferred because they can be
/// embedded into audio tags unchanged; `image/*` stays as a fallback for other artwork.
pub(crate) const COVER_ACCEPT: &str = "image/jpeg,image/png;q=0.9,image/*;q=0.8";

fn cover_request_headers(url: &Url) -> Vec<(String, String)> {
    let mut headers = vec![
        ("Accept".into(), COVER_ACCEPT.into()),
        ("User-Agent".into(), "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36".into()),
        ("Accept-Encoding".into(), "identity".into()),
    ];
    if let Some(r) = origin_hint(url) {
        headers.push(("Referer".into(), r.into()));
    }
    headers
}

pub async fn fetch_cover(http: &ProxyAwareHttpClient, origin: &Url) -> Result<ImageResponse> {
    let mut url = checked_url(origin.clone()).ok_or_else(|| invalid("来源不可用"))?;
    if url
        .host_str()
        .is_some_and(|h| h.ends_with(".music.126.net"))
        && !url
            .query_pairs()
            .any(|(k, _)| k == "param" || k == "thumbnail")
    {
        url.query_pairs_mut().append_pair("param", "500y500");
    }
    let mut route = MediaRoute::Auto;
    let result = fetch_via(http, url.clone(), &mut route).await;
    // Decide before reading the body. A size limit or read error is not a bad proxy.
    let response = match result {
        Ok(r) if super::Kind::Image.accepts(content_type(&r)) => r,
        _ if route == MediaRoute::UsedProbe => {
            fetch_via(http, url, &mut MediaRoute::SkipProbe).await?
        }
        other => other?,
    };
    read_image_response(response).await
}

async fn fetch_via(
    http: &ProxyAwareHttpClient,
    mut url: Url,
    route: &mut MediaRoute,
) -> Result<reqwest::Response> {
    for hops in 0..=5 {
        let headers = cover_request_headers(&url);
        let r = http
            .media_get(&url, &headers, route)
            .await
            .map_err(|_| invalid("连接失败"))?;
        if r.status().is_redirection() {
            let next = r
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| url.join(s).ok())
                .and_then(checked_url)
                .ok_or_else(|| invalid("重定向不可用"))?;
            if hops == 5 || (url.scheme() == "https" && next.scheme() != "https") {
                return Err(invalid("重定向不可用"));
            }
            url = next;
            continue;
        }
        if r.status() != reqwest::StatusCode::OK {
            return Err(invalid("音源未返回图片"));
        }
        return Ok(r);
    }
    Err(invalid("重定向过多"))
}

/// Identify a raster image format from its magic bytes. Deliberately dependency-free: this crate
/// does not link the `image` decoder, and MIME correction only needs the leading signature.
fn sniff_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        Some("image/png")
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some("image/jpeg")
    } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"BM") {
        Some("image/bmp")
    } else if bytes.len() >= 4 && matches!(&bytes[0..4], [b'I', b'I', 0x2A, 0x00] | [b'M', b'M', 0x00, 0x2A]) {
        Some("image/tiff")
    } else {
        None
    }
}

/// Canonicalize a declared image MIME: non-standard `image/jpg` and other aliases become their
/// standard spelling. Unknown values are only lower-cased.
fn normalize_declared_image_mime(raw: &str) -> String {
    let m = raw
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match m.as_str() {
        "image/jpg" | "image/pjpeg" | "image/jfif" => "image/jpeg".into(),
        "image/x-png" | "image/x-png-8" => "image/png".into(),
        _ => m,
    }
}

fn content_type(r: &reqwest::Response) -> &str {
    r.headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

pub(crate) async fn read_image_response(mut r: reqwest::Response) -> Result<ImageResponse> {
    let declared = content_type(&r)
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !super::Kind::Image.accepts(&declared)
        || r.content_length()
            .is_some_and(|n| n > MAX_IMAGE_BYTES as u64)
    {
        return Err(invalid("图片格式或大小不受支持"));
    }
    let policy = r
        .headers()
        .get_all("cache-control")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','));
    let cacheable = !policy
        .map(|v| v.trim().to_ascii_lowercase().replace(' ', ""))
        .any(|v| {
            matches!(
                v.split('=').next().unwrap_or(""),
                "private" | "no-store" | "no-cache"
            ) || v == "max-age=0"
        })
        && !r.headers().contains_key("set-cookie")
        && !r
            .headers()
            .get("vary")
            .and_then(|s| s.to_str().ok())
            .is_some_and(|v| {
                v.split(',').any(|s| {
                    matches!(
                        s.trim().to_ascii_lowercase().as_str(),
                        "*" | "cookie" | "authorization"
                    )
                })
            });
    let mut bytes =
        Vec::with_capacity(r.content_length().unwrap_or(0).min(MAX_IMAGE_BYTES as u64) as usize);
    while let Some(part) = r.chunk().await.map_err(|_| invalid("读取中断"))? {
        if part.len() > MAX_IMAGE_BYTES - bytes.len() {
            return Err(invalid("图片过大"));
        }
        bytes.extend_from_slice(&part);
    }
    if bytes.is_empty() {
        return Err(invalid("图片为空"));
    }
    // Trust the real bytes over the header: CDNs mislabel PNG/JPEG/WebP or send `image/jpg`.
    // When the bytes are a known raster format, report that canonical MIME so caches and
    // downstream consumers get an accurate value; otherwise keep the normalized declaration
    // (for example SVG, which has no fixed magic prefix).
    let mime = sniff_image_mime(&bytes)
        .map(str::to_owned)
        .unwrap_or_else(|| normalize_declared_image_mime(&declared));
    Ok(ImageResponse {
        bytes,
        mime,
        cacheable,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(
        content_type: Option<&str>,
        body: Vec<u8>,
        extra: &[(&str, &str)],
    ) -> reqwest::Response {
        let mut builder = http::Response::builder().status(200);
        if let Some(ct) = content_type {
            builder = builder.header("content-type", ct);
        }
        for (k, v) in extra {
            builder = builder.header(*k, *v);
        }
        builder.body(reqwest::Body::from(body)).unwrap().into()
    }

    #[test]
    fn cover_accept_prefers_embeddable_jpeg_and_png() {
        assert_eq!(COVER_ACCEPT, "image/jpeg,image/png;q=0.9,image/*;q=0.8");
        let url = Url::parse("https://artwork.example/cover").unwrap();
        let headers = cover_request_headers(&url);
        let accept = headers.iter().find(|(k, _)| k == "Accept").map(|(_, v)| v.as_str());
        assert_eq!(accept, Some(COVER_ACCEPT));
        assert!(!headers.iter().any(|(_, v)| v.starts_with("image/webp")));
        // Platform CDNs still receive their Referer hint alongside the narrowed Accept.
        let ncm = Url::parse("https://p1.music.126.net/abc.jpg").unwrap();
        assert!(
            cover_request_headers(&ncm)
                .iter()
                .any(|(k, v)| k == "Referer" && v == "https://music.163.com/")
        );
    }

    #[test]
    fn sniff_image_mime_recognizes_real_signatures() {
        assert_eq!(
            sniff_image_mime(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0, 0]),
            Some("image/png")
        );
        assert_eq!(sniff_image_mime(&[0xFF, 0xD8, 0xFF, 0xE0]), Some("image/jpeg"));
        assert_eq!(sniff_image_mime(b"RIFF\x10\x00\x00\x00WEBPVP8 "), Some("image/webp"));
        assert_eq!(sniff_image_mime(b"GIF89a..."), Some("image/gif"));
        assert_eq!(sniff_image_mime(b"GIF87a..."), Some("image/gif"));
        assert_eq!(sniff_image_mime(b"BM\x00\x00"), Some("image/bmp"));
        assert_eq!(sniff_image_mime(&[b'I', b'I', 0x2A, 0x00]), Some("image/tiff"));
        assert_eq!(sniff_image_mime(b"<svg xmlns='http://www.w3.org/2000/svg'/>"), None);
        assert_eq!(sniff_image_mime(b"plain text"), None);
        assert_eq!(sniff_image_mime(&[]), None);
    }

    #[test]
    fn declared_mime_aliases_are_canonicalized() {
        assert_eq!(normalize_declared_image_mime("image/jpg"), "image/jpeg");
        assert_eq!(normalize_declared_image_mime(" IMAGE/JPG ; charset=x"), "image/jpeg");
        assert_eq!(normalize_declared_image_mime("image/x-png"), "image/png");
        assert_eq!(normalize_declared_image_mime("image/svg+xml"), "image/svg+xml");
        assert_eq!(normalize_declared_image_mime("image/webp"), "image/webp");
    }

    #[tokio::test]
    async fn read_image_response_reports_real_bytes_over_misleading_headers() {
        // JPEG bytes with non-standard image/jpg -> canonical image/jpeg.
        let jpeg = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F'];
        let img = read_image_response(response(Some("image/jpg"), jpeg.clone(), &[]))
            .await
            .unwrap();
        assert_eq!(img.mime, "image/jpeg");
        assert_eq!(img.bytes, jpeg);
        assert!(img.cacheable);

        // JPEG bytes declared as image/png -> real bytes win.
        let img = read_image_response(response(Some("image/png"), jpeg.clone(), &[]))
            .await
            .unwrap();
        assert_eq!(img.mime, "image/jpeg");

        // PNG bytes declared as image/jpeg -> real bytes win.
        let png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00];
        let img = read_image_response(response(Some("image/jpeg"), png.clone(), &[]))
            .await
            .unwrap();
        assert_eq!(img.mime, "image/png");
        assert_eq!(img.bytes, png);

        // WebP bytes keep the real MIME regardless of the declared header.
        let webp = b"RIFF\x10\x00\x00\x00WEBPVP8 ".to_vec();
        let img = read_image_response(response(Some("image/jpeg"), webp.clone(), &[]))
            .await
            .unwrap();
        assert_eq!(img.mime, "image/webp");
        assert_eq!(img.bytes, webp);

        // SVG (no magic prefix) keeps its declared type so display rasterization still works.
        let svg = b"<svg xmlns='http://www.w3.org/2000/svg'/>".to_vec();
        let img = read_image_response(response(Some("image/svg+xml"), svg.clone(), &[]))
            .await
            .unwrap();
        assert_eq!(img.mime, "image/svg+xml");
        assert_eq!(img.bytes, svg);
    }

    #[tokio::test]
    async fn read_image_response_keeps_size_cache_and_error_semantics() {
        let png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
        // Cache policy still derived from headers.
        let private = read_image_response(response(
            Some("image/png"),
            png.clone(),
            &[("cache-control", "private, no-store")],
        ))
        .await
        .unwrap();
        assert!(!private.cacheable);
        let cookie = read_image_response(response(
            Some("image/png"),
            png.clone(),
            &[("set-cookie", "a=b")],
        ))
        .await
        .unwrap();
        assert!(!cookie.cacheable);

        // Empty body still rejected.
        assert!(read_image_response(response(Some("image/png"), vec![], &[])).await.is_err());
        // Non-image content types are still rejected before reading.
        assert!(read_image_response(response(Some("text/html"), png.clone(), &[])).await.is_err());
        // Oversized body is still rejected before any pixel handling.
        let huge = response(Some("image/png"), vec![0u8; MAX_IMAGE_BYTES + 1], &[]);
        assert!(read_image_response(huge).await.is_err());
        // A missing/empty content-type is still accepted for image bytes (existing leniency).
        let img = read_image_response(response(None, png.clone(), &[])).await.unwrap();
        assert_eq!(img.mime, "image/png");
    }
}
