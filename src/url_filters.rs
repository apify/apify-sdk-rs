//! URL filters of Actor inputs: globs and pseudo-URLs with request options, as the `globs` and
//! `pseudoUrls` input fields send them (`createTransformRequestFunction` of the JS SDK).

use crawlee::core::RequestOptions;
use crawlee::utils::UrlPattern;
use crawlee::utils::js::translate_regex;
use crawlee::utils::patterns::UrlMatcher;
use fancy_regex::Regex;
use indexmap::IndexMap;
use serde::Deserialize;
use serde_json::{Map, Value};

/// Options applied to the requests a pattern matches.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", default)]
pub struct UrlPatternRequestOptions {
    pub method: Option<String>,
    pub payload: Option<String>,
    pub label: Option<String>,
    pub user_data: Option<Map<String, Value>>,
    pub headers: Option<IndexMap<String, String>>,
}

/// A glob, alone or with request options.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum GlobInput {
    Glob(String),
    WithOptions {
        glob: String,
        #[serde(flatten)]
        options: Box<UrlPatternRequestOptions>,
    },
}

/// A pseudo-URL, alone or with request options.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum PseudoUrlInput {
    Purl(String),
    WithOptions {
        purl: String,
        #[serde(flatten)]
        options: Box<UrlPatternRequestOptions>,
    },
}

/// The values of the `globs` and `pseudoUrls` input fields. As in JS, an item that is `null`, or
/// has no string pattern (`glob` or `purl`), is skipped.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", default)]
pub struct UrlPatternFilters {
    #[serde(deserialize_with = "patterns_with_key::<_, GlobInput, GlobKey>")]
    pub globs: Vec<GlobInput>,
    #[serde(deserialize_with = "patterns_with_key::<_, PseudoUrlInput, PurlKey>")]
    pub pseudo_urls: Vec<PseudoUrlInput>,
}

/// The key of the pattern of an item with options.
trait PatternKey {
    const KEY: &'static str;
}

struct GlobKey;
impl PatternKey for GlobKey {
    const KEY: &'static str = "glob";
}

struct PurlKey;
impl PatternKey for PurlKey {
    const KEY: &'static str = "purl";
}

/// The items of a pattern list, without those JS skips: `null`, and any but a string or an
/// object whose pattern is a string. A `null` list is empty.
fn patterns_with_key<'de, D, T, K>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
    K: PatternKey,
{
    let items = Option::<Vec<Value>>::deserialize(deserializer)?.unwrap_or_default();
    items
        .into_iter()
        .filter(|item| match item {
            Value::String(_) => true,
            Value::Object(item) => item.get(K::KEY).is_some_and(Value::is_string),
            _ => false,
        })
        .map(|item| serde_json::from_value(item).map_err(serde::de::Error::custom))
        .collect()
}

#[derive(Debug, thiserror::Error)]
pub enum UrlFilterError {
    #[error("Invalid pseudoUrl pattern '{purl}': {message}")]
    PseudoUrl { purl: String, message: String },
    #[error(transparent)]
    Glob(#[from] crawlee::utils::patterns::PatternError),
}

/// The regular expression of a pseudo-URL: the URL, with `[regex]` sections, matched
/// case-insensitively as a whole (`purlToRegExp` of `@apify/pseudo_url`). The sections are
/// JavaScript regular expressions, as in JS: `\d` and `\w` are ASCII-only, a backreference or a
/// look-around works.
pub fn purl_to_regex(purl: &str) -> Result<Regex, UrlFilterError> {
    let error = |message: String| UrlFilterError::PseudoUrl { purl: purl.to_owned(), message };
    let trimmed = purl.trim();
    if trimmed.is_empty() {
        return Err(error(format!("Cannot parse PURL '{trimmed}': it must be an non-empty string")));
    }
    let mut regex = String::from("(?i)^");
    let mut section = String::new();
    let mut open_brackets = 0usize;
    for ch in trimmed.chars() {
        if ch == '[' && {
            open_brackets += 1;
            open_brackets == 1
        } {
            section.clear();
        } else if ch == ']' && open_brackets > 0 && {
            open_brackets -= 1;
            open_brackets == 0
        } {
            regex.push('(');
            regex.push_str(&translate_regex(&section, false));
            regex.push(')');
        } else if open_brackets > 0 {
            section.push(ch);
        } else if ch.is_ascii_alphanumeric() {
            regex.push(ch);
        } else {
            regex.push_str(&format!("\\x{{{:02x}}}", ch as u32));
        }
    }
    if open_brackets > 0 {
        // An unclosed section: JS's `RegExp` gets `(` and the rest, which it rejects.
        return Err(error("unterminated group".to_owned()));
    }
    regex.push('$');
    Regex::new(&regex).map_err(|err| error(err.to_string()))
}

struct Pattern {
    matcher: UrlMatcher,
    options: UrlPatternRequestOptions,
}

/// Applies the options of the first pattern a request matches.
pub struct RequestTransform {
    patterns: Vec<Pattern>,
}

impl RequestTransform {
    /// The transform of `filters`, or `None` when they have no patterns (requests stay unchanged).
    /// Empty patterns are skipped.
    pub fn new(filters: &UrlPatternFilters) -> Result<Option<Self>, UrlFilterError> {
        let mut patterns = Vec::new();
        for glob in &filters.globs {
            let (glob, options) = match glob {
                GlobInput::Glob(glob) => (glob, UrlPatternRequestOptions::default()),
                GlobInput::WithOptions { glob, options } => (glob, (**options).clone()),
            };
            if glob.trim().is_empty() {
                continue;
            }
            patterns.push(Pattern { matcher: UrlMatcher::compile(&UrlPattern::glob(glob.trim()))?, options });
        }
        for purl in &filters.pseudo_urls {
            let (purl, options) = match purl {
                PseudoUrlInput::Purl(purl) => (purl, UrlPatternRequestOptions::default()),
                PseudoUrlInput::WithOptions { purl, options } => (purl, (**options).clone()),
            };
            if purl.trim().is_empty() {
                continue;
            }
            patterns.push(Pattern { matcher: UrlMatcher::Regex(purl_to_regex(purl)?), options });
        }
        Ok((!patterns.is_empty()).then_some(RequestTransform { patterns }))
    }

    /// The request options with the options of the first matching pattern, which replace the
    /// request's (`userData` too, as a whole), or `None` when none matches. As in JS, the request is
    /// made from them after: a `GET` with a payload is an error then.
    pub fn apply(&self, mut request: RequestOptions) -> Option<RequestOptions> {
        let pattern = self.patterns.iter().find(|pattern| pattern.matcher.is_match(&request.url))?;
        let options = &pattern.options;
        if let Some(method) = &options.method {
            request.method = Some(method.clone());
        }
        if let Some(payload) = &options.payload {
            request.payload = Some(payload.clone());
        }
        if let Some(headers) = &options.headers {
            request.headers = headers.clone();
        }
        if let Some(user_data) = &options.user_data {
            request.user_data = user_data.clone();
        }
        if let Some(label) = &options.label {
            request.label = Some(label.clone());
        }
        Some(request)
    }

    /// For [`EnqueueLinksOptions::transform`](crawlee::EnqueueLinksOptions::transform): `None`
    /// skips the request.
    pub fn into_fn(self) -> impl Fn(RequestOptions) -> Option<RequestOptions> + Send + Sync + 'static {
        move |request| self.apply(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pseudo_urls_match_like_js() {
        let purl = purl_to_regex("http://www.example.com/pages/[(\\w|-)*]").unwrap();
        let matches = |regex: &Regex, url: &str| regex.is_match(url).unwrap();
        assert!(matches(&purl, "http://www.example.com/pages/"));
        assert!(matches(&purl, "HTTP://WWW.EXAMPLE.COM/pages/my-awesome-page"));
        assert!(!matches(&purl, "http://www.example.com/pages/a/b"));
        assert!(!matches(&purl, "http://www-example.com/pages/"), "the dot is literal");
        let query = purl_to_regex("http://www.example.com/search?do[\\x5B]load[\\x5D]=1").unwrap();
        assert!(matches(&query, "http://www.example.com/search?do[load]=1"));
        assert!(purl_to_regex("  ").is_err());
        assert!(purl_to_regex("http://a.dev/[(x]").is_err());

        // The sections are JavaScript regular expressions: `\d` is ASCII-only, and look-arounds
        // and backreferences work.
        let digits = purl_to_regex("http://a.dev/[\\d+]").unwrap();
        assert!(matches(&digits, "http://a.dev/42"));
        assert!(!matches(&digits, "http://a.dev/\u{0664}\u{0662}"), "Arabic-Indic digits");
        let lookahead = purl_to_regex("http://a.dev/[(?!admin)\\w+]").unwrap();
        assert!(matches(&lookahead, "http://a.dev/blog"));
        assert!(!matches(&lookahead, "http://a.dev/admin"));
        // Group numbers count the group each section is wrapped in, as in JS.
        let repeated = purl_to_regex("http://a.dev/[(\\w+)-\\2]").unwrap();
        assert!(matches(&repeated, "http://a.dev/ab-ab"));
        assert!(!matches(&repeated, "http://a.dev/ab-cd"));
    }

    #[test]
    fn the_first_matching_pattern_sets_the_options() {
        let filters: UrlPatternFilters = serde_json::from_value(serde_json::json!({
            "globs": ["https://a.dev/blog/**", { "glob": "https://a.dev/**", "label": "OTHER", "method": "post" }],
            "pseudoUrls": [{ "purl": "https://b.dev/[\\d+]", "userData": { "kind": "number" } }, ""],
        }))
        .unwrap();
        let transform = RequestTransform::new(&filters).unwrap().unwrap();
        let apply = |url| transform.apply(RequestOptions::new(url)).map(|options| options.build().unwrap());
        let blog = apply("https://a.dev/blog/post").unwrap();
        assert_eq!((blog.label(), blog.method.as_str()), (None, "GET"));
        let other = apply("https://A.dev/x").unwrap();
        assert_eq!((other.label(), other.method.as_str()), (Some("OTHER"), "POST"));
        let number = apply("https://b.dev/42").unwrap();
        assert_eq!(number.user_data["kind"], "number");
        assert!(apply("https://c.dev/").is_none());

        assert!(RequestTransform::new(&UrlPatternFilters::default()).unwrap().is_none());
    }

    #[test]
    fn items_without_a_string_pattern_are_skipped() {
        let filters: UrlPatternFilters = serde_json::from_value(serde_json::json!({
            "globs": [null, 5, ["x"], { "glob": 5 }, { "label": "X" }, "https://a.dev/**"],
            "pseudoUrls": null,
        }))
        .unwrap();
        assert_eq!(filters.globs, [GlobInput::Glob("https://a.dev/**".to_owned())]);
        assert!(filters.pseudo_urls.is_empty());
        // Options of the wrong type are still an error.
        let wrong = serde_json::json!({ "pseudoUrls": [{ "purl": "https://a.dev/", "method": 5 }] });
        assert!(serde_json::from_value::<UrlPatternFilters>(wrong).is_err());
    }

    #[test]
    fn a_pattern_giving_a_get_request_a_payload_fails_the_request() {
        let filters: UrlPatternFilters =
            serde_json::from_value(serde_json::json!({ "globs": [{ "glob": "https://a.dev/**", "payload": "x" }] }))
                .unwrap();
        let transform = RequestTransform::new(&filters).unwrap().unwrap();
        let options = transform.apply(RequestOptions::new("https://a.dev/x")).unwrap();
        assert!(options.build().is_err(), "as JS's Request throws");
    }

    #[tokio::test]
    async fn the_transform_plugs_into_enqueue_links() {
        let filters: UrlPatternFilters =
            serde_json::from_value(serde_json::json!({ "globs": ["https://a.dev/**"] })).unwrap();
        let transform = RequestTransform::new(&filters).unwrap().unwrap();
        let _options = crawlee::EnqueueLinksOptions::new().transform(transform.into_fn());
    }
}
