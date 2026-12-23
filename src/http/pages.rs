use crate::{
    activitypub::instant,
    config::Config,
    i18n::{self, Language},
    model::groups::{Entries, Group},
};
use axum::{
    http::{HeaderMap, HeaderValue, header},
    response::{Html, IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use std::fmt::Write;
fn esc(text: &str) -> String {
    html_escape::encode_double_quoted_attribute(text).into_owned()
}
fn safe_href(text: &str) -> Option<String> {
    let url = url::Url::parse(text).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none())
    .then(|| esc(text))
}
fn language(cfg: &Config, h: &HeaderMap) -> Language {
    i18n::negotiate(
        h.get(header::ACCEPT_LANGUAGE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or(""),
        &cfg.server.default_locale,
    )
}
fn layout(
    cfg: &Config,
    lang: Language,
    title: &str,
    alternate: Option<&str>,
    body: String,
) -> Response {
    let mut html = format!(
        "<!doctype html><html lang=\"{}\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>{}</title><style>{}</style>",
        lang.tag,
        esc(title),
        include_str!("style.css")
    );
    if let Some(uri) = alternate {
        let _ = write!(
            html,
            "<link rel=\"alternate\" type=\"application/activity+json\" href=\"{}\">",
            esc(uri)
        );
    }
    let _ = write!(
        html,
        "</head><body><header><a href=\"/\">{}</a></header><main>{body}</main></body></html>",
        esc(&cfg.server.name)
    );
    let mut r = Html(html).into_response();
    r.headers_mut()
        .insert(header::CONTENT_LANGUAGE, HeaderValue::from_static(lang.tag));
    r.headers_mut()
        .insert(header::VARY, HeaderValue::from_static("Accept-Language"));
    r
}
pub fn home(cfg: &Config, h: &HeaderMap, groups: &[(String, Option<String>)]) -> Response {
    let l = language(cfg, h);
    let mut s = format!(
        "<h1>{}</h1><p>{}</p><h2>{}</h2>",
        esc(&cfg.server.name),
        esc(&cfg.server.description),
        l.groups
    );
    if groups.is_empty() {
        let _ = write!(s, "<p>{}</p>", l.empty);
    } else {
        s.push_str("<ul>");
        for (name, nickname) in groups {
            let _ = write!(
                s,
                "<li><a href=\"/club/{}\">{}</a><small>@{}@{}</small></li>",
                esc(name),
                esc(nickname.as_deref().unwrap_or(name)),
                esc(name),
                esc(cfg.authority())
            );
        }
        s.push_str("</ul>");
    }
    let m = &cfg.site.maintainer;
    if !m.email.is_empty() {
        let _ = write!(
            s,
            "<footer>{} · <a href=\"mailto:{}\">{}</a></footer>",
            l.contact,
            esc(&m.email),
            esc(if m.name.is_empty() { &m.email } else { &m.name })
        );
    } else if !m.name.is_empty() {
        let _ = write!(s, "<footer>{} · {}</footer>", l.contact, esc(&m.name));
    }
    layout(cfg, l, &cfg.server.name, None, s)
}
pub fn profile(cfg: &Config, h: &HeaderMap, g: &Group, entries: &Entries) -> Response {
    let l = language(cfg, h);
    let (title, summary) = g.display(cfg);
    let mut s = String::new();
    for (class, src) in [
        (
            "banner",
            g.banner.as_deref().unwrap_or(&cfg.profiles.banner),
        ),
        (
            "avatar",
            g.avatar.as_deref().unwrap_or(&cfg.profiles.avatar),
        ),
    ] {
        if let Some(img) = safe_href(src) {
            let _ = write!(
                s,
                "<img class=\"{class}\" src=\"{img}\" alt=\"\" loading=\"lazy\" referrerpolicy=\"no-referrer\">"
            );
        }
    }
    let _ = write!(
        s,
        "<h1>{}</h1><small>@{}@{}</small><div>{}</div><h2>{}</h2>",
        esc(&title),
        esc(&g.name),
        esc(cfg.authority()),
        ammonia::clean(&summary),
        l.posts
    );
    if entries.items.is_empty() {
        let _ = write!(s, "<p>{}</p>", l.no_posts);
    }
    for e in &entries.items {
        let _ = write!(
            s,
            "<article><strong>{}</strong> <time datetime=\"{}\">{}</time>",
            esc(&e.name),
            instant(e.created),
            DateTime::<Utc>::from_timestamp(e.created, 0)
                .unwrap_or_default()
                .with_timezone(&cfg.instance.timezone)
                .format("%Y-%m-%d %H:%M %Z")
        );
        if let Some(cw) = &e.summary
            && !cw.is_empty()
        {
            let _ = write!(
                s,
                "<details><summary>{}</summary>{}</details>",
                esc(cw),
                ammonia::clean(&e.content)
            );
        } else {
            s.push_str(&ammonia::clean(&e.content));
        }
        if let Some(href) = safe_href(&e.object) {
            let _ = write!(
                s,
                "<a class=\"original\" href=\"{href}\" rel=\"nofollow noreferrer\">{}</a>",
                l.original
            );
        }
        s.push_str("</article>");
    }
    s.push_str("<nav>");
    if entries.newer
        && let Some(e) = entries.items.first()
    {
        let _ = write!(
            s,
            "<a rel=\"prev\" href=\"?min={}.{}\">← {}</a>",
            e.created, e.id, l.newer
        );
    }
    if entries.older
        && let Some(e) = entries.items.last()
    {
        let _ = write!(
            s,
            "<a rel=\"next\" href=\"?max={}.{}\">{} →</a>",
            e.created, e.id, l.older
        );
    }
    s.push_str("</nav>");
    layout(cfg, l, &title, Some(&cfg.group_uri(&g.name)), s)
}
