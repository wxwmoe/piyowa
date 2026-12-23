#[derive(Clone, Copy)]
pub struct Language {
    pub tag: &'static str,
    pub groups: &'static str,
    pub empty: &'static str,
    pub posts: &'static str,
    pub no_posts: &'static str,
    pub newer: &'static str,
    pub older: &'static str,
    pub original: &'static str,
    pub contact: &'static str,
}
const EN: Language = Language {
    tag: "en",
    groups: "Active groups",
    empty: "No groups have posted in the past 30 days.",
    posts: "Posts",
    no_posts: "This group has no public posts yet.",
    newer: "Newer",
    older: "Older",
    original: "Original post",
    contact: "Contact",
};
const JA: Language = Language {
    tag: "ja",
    groups: "最近のグループ",
    empty: "過去30日間に投稿したグループはありません。",
    posts: "投稿",
    no_posts: "公開された投稿はまだありません。",
    newer: "新しい投稿",
    older: "以前の投稿",
    original: "元の投稿",
    contact: "連絡先",
};
const CN: Language = Language {
    tag: "zh-CN",
    groups: "近期活跃群组",
    empty: "最近 30 天还没有群组发布帖子。",
    posts: "帖子",
    no_posts: "这个群组还没有公开帖子。",
    newer: "较新帖子",
    older: "较早帖子",
    original: "查看原帖",
    contact: "联系维护者",
};
const TW: Language = Language {
    tag: "zh-TW",
    groups: "近期活躍群組",
    empty: "最近 30 天沒有群組發文。",
    posts: "貼文",
    no_posts: "這個群組還沒有公開貼文。",
    newer: "較新的貼文",
    older: "較早的貼文",
    original: "查看原文",
    contact: "聯絡維護者",
};
const HK: Language = Language {
    tag: "zh-HK",
    groups: "近期活躍群組",
    empty: "過去 30 天未有群組發帖。",
    posts: "帖子",
    no_posts: "這個群組暫時未有公開帖子。",
    newer: "較新的帖子",
    older: "較早的帖子",
    original: "查看原帖",
    contact: "聯絡維護者",
};
pub fn lookup(tag: &str) -> Option<Language> {
    let s = tag.trim().replace('_', "-").to_ascii_lowercase();
    let parts: Vec<_> = s.split('-').collect();
    Some(match parts.first().copied()? {
        "en" => EN,
        "ja" => JA,
        "yue" => HK,
        "zh" if parts.iter().any(|v| matches!(*v, "hk" | "mo" | "yue")) => HK,
        "zh" if parts.iter().any(|v| matches!(*v, "tw" | "hant")) => TW,
        "zh" => CN,
        _ => return None,
    })
}
pub fn negotiate(header: &str, default: &str) -> Language {
    let mut best = None;
    let mut score = 0.0_f32;
    for part in header.split(',') {
        let mut attrs = part.trim().split(';');
        let tag = attrs.next().unwrap_or("");
        let q = attrs
            .find_map(|v| v.trim().strip_prefix("q="))
            .map_or(1., |v| v.parse::<f32>().unwrap_or(0.));
        if q > score
            && q <= 1.
            && let Some(lang) = lookup(tag)
        {
            score = q;
            best = Some(lang);
        }
    }
    best.or_else(|| lookup(default)).unwrap_or(EN)
}

pub fn message_language(object: &serde_json::Value, default: &str) -> Language {
    object["contentMap"]
        .as_object()
        .and_then(|entries| entries.keys().find_map(|tag| lookup(tag)))
        .or_else(|| lookup(default))
        .unwrap_or(EN)
}

pub fn notice_text(
    language: Language,
    code: &str,
    group: &str,
    rule: Option<&crate::config::Rule>,
) -> anyhow::Result<String> {
    use std::{collections::BTreeMap, sync::LazyLock};
    static MESSAGES: LazyLock<BTreeMap<String, BTreeMap<String, String>>> = LazyLock::new(|| {
        serde_json::from_str(include_str!("i18n/notices.json"))
            .expect("bundled notice translations")
    });
    let template = MESSAGES
        .get(language.tag)
        .and_then(|m| m.get(code))
        .ok_or_else(|| anyhow::anyhow!("unknown notice translation {code}"))?;
    let mut text = template.replace("{group}", group);
    if let Some(rule) = rule {
        text = text
            .replace("{hours}", &rule.window_hours.to_string())
            .replace("{limit}", &rule.limit.to_string());
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Rule, RuleType};
    use serde_json::json;

    #[test]
    fn notification_languages_and_parameters() {
        let rule = Rule {
            group: "garden".into(),
            rule_type: RuleType::User,
            window_hours: 12,
            limit: 3,
        };
        for (tag, expected) in [
            ("en-GB", "en"),
            ("ja-JP", "ja"),
            ("zh-SG", "zh-CN"),
            ("zh-Hant-TW", "zh-TW"),
            ("zh-yue", "zh-HK"),
        ] {
            let lang = message_language(&json!({"contentMap":{"xx":"unknown",(tag):"text"}}), "en");
            assert_eq!(lang.tag, expected);
            for code in [
                "limit-user",
                "limit-club",
                "limit-dupl",
                "limit-site",
                "create-limit",
                "banned-actor",
                "banned-host",
                "banned-club",
            ] {
                let text = notice_text(lang, code, "garden", Some(&rule)).unwrap();
                assert!(!text.contains('{'));
                if code.starts_with("limit-") {
                    assert!(text.contains("garden") && text.contains("12") && text.contains('3'));
                }
            }
        }
    }
}
