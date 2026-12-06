//! The page itself, compiled in: no build step, no CDN, nothing fetched from
//! anywhere but this machine — which is also what lets the CSP say `'self'`.

pub const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; \
img-src 'self' blob: data:; media-src 'self' blob:; connect-src 'self'; \
manifest-src 'self'; worker-src 'self'; frame-ancestors 'none'; base-uri 'none'; \
form-action 'none'";

pub fn asset(path: &str) -> Option<(&'static str, &'static [u8])> {
    Some(match path {
        "/" | "/index.html" => (
            "text/html; charset=utf-8",
            include_bytes!("assets/index.html"),
        ),
        "/app.js" => (
            "text/javascript; charset=utf-8",
            include_bytes!("assets/app.js"),
        ),
        "/app.css" => ("text/css; charset=utf-8", include_bytes!("assets/app.css")),
        "/sw.js" => (
            "text/javascript; charset=utf-8",
            include_bytes!("assets/sw.js"),
        ),
        "/manifest.webmanifest" => (
            "application/manifest+json",
            include_bytes!("assets/manifest.webmanifest"),
        ),
        "/icon.svg" => ("image/svg+xml", include_bytes!("assets/icon.svg")),
        _ => return None,
    })
}
