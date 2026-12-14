//! The input of an Actor run: the `INPUT` record of the default key-value store, or locally an
//! `INPUT` / `INPUT.json` file in the working or default key-value store directory.

use std::path::Path;

use bytes::Bytes;
use serde_json::{Map, Value};

pub(crate) const JSON_CONTENT_TYPE: &str = "application/json; charset=utf-8";
pub(crate) const BINARY_CONTENT_TYPE: &str = "application/octet-stream";

/// Why the input could not be read (`ActorInputError` codes of the JS SDK).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorInputErrorCode {
    NotFound,
    MultipleFiles,
    DecryptionFailed,
    ParseFailed,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ActorInputError {
    pub code: ActorInputErrorCode,
    pub message: String,
    #[source]
    pub source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl ActorInputError {
    pub(crate) fn new(code: ActorInputErrorCode, message: impl Into<String>) -> Self {
        ActorInputError { code, message: message.into(), source: None }
    }

    pub(crate) fn caused_by(mut self, source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        self.source = Some(source.into());
        self
    }
}

/// Why [`Actor::get_input`](crate::Actor::get_input) failed: an input problem, or, passed through
/// as is (as JS does), a failure to read the storage or a file.
///
/// ```no_run
/// # use apify::{Actor, ActorInputErrorCode, GetInputError};
/// # async fn run() -> Result<(), GetInputError> {
/// let input: serde_json::Value = match Actor::get_input().await {
///     Err(GetInputError::Input(err)) if err.code == ActorInputErrorCode::NotFound => serde_json::json!({}),
///     input => input?,
/// };
/// # Ok(())
/// # }
/// ```
#[derive(Debug, thiserror::Error)]
pub enum GetInputError {
    #[error(transparent)]
    Input(#[from] ActorInputError),
    #[error(transparent)]
    Storage(#[from] crawlee::core::StorageError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// The input as it was stored.
#[derive(Clone, Debug, PartialEq)]
pub enum Input {
    Json(Value),
    Text(String),
    Binary(Bytes),
}

impl Input {
    /// The input as JSON: text is a JSON string; binary input is not JSON.
    pub fn into_json(self) -> Option<Value> {
        match self {
            Input::Json(value) => Some(value),
            Input::Text(text) => Some(Value::String(text)),
            Input::Binary(_) => None,
        }
    }
}

/// Parses a stored value by its content type, like `parseInputValue` of the JS SDK: as
/// `KeyValueStore.getValue` would (`parseValue` of Crawlee), except that
/// `application/octet-stream`, the type of a local input file without an extension, is tried as
/// JSON first, and stays bytes when it is not JSON.
pub(crate) fn parse_input(value: Bytes, content_type: Option<&str>, source: &str) -> Result<Input, ActorInputError> {
    let media_type = content_type.and_then(|ct| ct.split(';').next()).map(|mt| mt.trim().to_ascii_lowercase());
    if media_type.as_deref() == Some(BINARY_CONTENT_TYPE) {
        return Ok(parse_json(&String::from_utf8_lossy(&value)).map(Input::Json).unwrap_or(Input::Binary(value)));
    }
    parse_value(value, content_type, source)
}

/// `parseValue` of Crawlee: JSON (or JSON5) for `application/json`, text for `text/*` and
/// `application/*xml`, decoded with the charset of the content type, and the bytes otherwise:
/// without a content type, with an invalid one, or with a charset Node does not know.
fn parse_value(value: Bytes, content_type: Option<&str>, source: &str) -> Result<Input, ActorInputError> {
    let Some(content_type) = content_type else { return Ok(Input::Binary(value)) };
    let mut parts = content_type.split(';');
    let essence = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
    let is_token = |text: &str| {
        !text.is_empty() && text.bytes().all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+.^_`|~-".contains(&b))
    };
    let valid = essence.split_once('/').is_some_and(|(kind, subtype)| is_token(kind) && is_token(subtype));
    let is_json = essence == "application/json";
    let is_text = essence.starts_with("text/") || (essence.starts_with("application/") && essence.ends_with("xml"));
    if !valid || !(is_json || is_text) {
        return Ok(Input::Binary(value));
    }
    let charset = parts.find_map(|param| {
        let (name, value) = param.split_once('=')?;
        name.trim().eq_ignore_ascii_case("charset").then(|| value.trim().trim_matches('"').to_owned())
    });
    let Some(text) =
        crawlee::core::storage::key_value_store::buffer_to_string(&value, charset.as_deref().unwrap_or("utf8"))
    else {
        return Ok(Input::Binary(value));
    };
    if !is_json {
        return Ok(Input::Text(text));
    }
    parse_json(&text).map(Input::Json).map_err(|err| {
        ActorInputError::new(ActorInputErrorCode::ParseFailed, format!("The input in {source} is not valid JSON."))
            .caused_by(err)
    })
}

/// `JSON.parse`, then JSON5 for hand-written files (comments, trailing commas, a BOM), as Crawlee
/// parses JSON records. Text that is neither fails with the JSON error.
fn parse_json(text: &str) -> Result<Value, serde_json::Error> {
    crawlee::utils::js::from_json(text).or_else(|err| {
        let mut value: Value = json5::from_str(text).map_err(|_| err)?;
        crawlee::utils::js::order_keys(&mut value);
        Ok(value)
    })
}

/// The input file in `directory` (described as `label` in messages): `<key>` or `<key>.json`, not both.
pub(crate) async fn read_input_file(
    directory: &Path,
    label: &str,
    input_key: &str,
) -> Result<Option<Input>, GetInputError> {
    let candidates = [(input_key.to_owned(), BINARY_CONTENT_TYPE), (format!("{input_key}.json"), JSON_CONTENT_TYPE)];
    let mut found = Vec::new();
    for (filename, content_type) in candidates {
        let path = directory.join(&filename);
        if tokio::fs::metadata(&path).await.is_ok_and(|metadata| metadata.is_file()) {
            found.push((filename, content_type, path));
        }
    }
    if found.len() > 1 {
        let names: Vec<String> = found.iter().map(|(filename, _, _)| format!("\"{filename}\"")).collect();
        return Err(ActorInputError::new(
            ActorInputErrorCode::MultipleFiles,
            format!("Found multiple input files in the {label}: {}. Keep only one of them.", names.join(", ")),
        )
        .into());
    }
    let Some((filename, content_type, path)) = found.pop() else { return Ok(None) };
    let value = tokio::fs::read(&path).await?;
    let source = format!("the \"{filename}\" file in the {label}");
    Ok(Some(parse_input(Bytes::from(value), Some(content_type), &source)?))
}

/// Where the input schema is looked for when `.actor/actor.json` does not say.
const DEFAULT_INPUT_SCHEMA_PATHS: [&str; 4] =
    [".actor/INPUT_SCHEMA.json", "INPUT_SCHEMA.json", ".actor/input_schema.json", "input_schema.json"];

/// The Actor's input schema in `directory`.
#[derive(Debug, PartialEq)]
pub(crate) enum InputSchema {
    Found(Value),
    /// The Actor declares no input schema.
    NotDefined,
    /// `.actor/actor.json` declares one that could not be read.
    Missing,
}

/// The JSON in the file at `path`, `None` when there is no such file (`readJSONIfExists` in JS).
/// A file that cannot be read or is not JSON fails, as `JSON.parse` throws in JS.
fn read_json(path: &Path) -> Result<Option<Value>, ActorInputError> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            let message = format!("Failed to read {}: {err}", path.display());
            return Err(ActorInputError::new(ActorInputErrorCode::ParseFailed, message).caused_by(err));
        }
    };
    serde_json::from_str(&text).map(Some).map_err(|err| {
        let message = format!("{} is not valid JSON: {err}", path.display());
        ActorInputError::new(ActorInputErrorCode::ParseFailed, message).caused_by(err)
    })
}

/// The Actor's input schema in `directory` (`readInputSchema` in JS). A malformed
/// `.actor/actor.json` or schema file fails.
pub(crate) fn read_input_schema(directory: &Path) -> Result<InputSchema, ActorInputError> {
    let actor_json = read_json(&directory.join(".actor/actor.json"))?;
    let declared = actor_json.as_ref().and_then(|config| config.get("input"));
    match declared {
        // `typeof input === 'object'` in JS, which `null` is too: no schema then.
        Some(Value::Null) => return Ok(InputSchema::Missing),
        Some(schema @ (Value::Object(_) | Value::Array(_))) => return Ok(InputSchema::Found(schema.clone())),
        Some(Value::String(path)) => {
            let schema = read_json(&directory.join(".actor").join(path))?;
            return Ok(schema.map_or(InputSchema::Missing, InputSchema::Found));
        }
        _ => {}
    }
    for path in DEFAULT_INPUT_SCHEMA_PATHS {
        if let Some(schema) = read_json(&directory.join(path))?.filter(|schema| crate::js::truthy(Some(schema))) {
            return Ok(InputSchema::Found(schema));
        }
    }
    let declares_input = crate::js::truthy(declared);
    Ok(if declares_input { InputSchema::Missing } else { InputSchema::NotDefined })
}

/// The input with the top-level defaults of the schema filled in.
pub(crate) fn apply_defaults(input: Map<String, Value>, schema: &Value) -> Map<String, Value> {
    let mut merged = Map::new();
    if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
        for (key, field) in properties {
            if let Some(default) = field.get("default") {
                merged.insert(key.clone(), default.clone());
            }
        }
    }
    merged.extend(input);
    merged
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn values_are_parsed_by_content_type() {
        let parse = |value: &str, content_type| parse_input(Bytes::from(value.to_owned()), content_type, "test");
        assert_eq!(parse(r#"{"a":1}"#, Some("application/json; charset=utf-8")).unwrap(), Input::Json(json!({"a": 1})));
        assert_eq!(parse(r#"{"a":1}"#, Some(BINARY_CONTENT_TYPE)).unwrap(), Input::Json(json!({"a": 1})));
        assert_eq!(parse("raw", Some(BINARY_CONTENT_TYPE)).unwrap(), Input::Binary(Bytes::from("raw")));
        assert_eq!(parse("hello", Some("text/plain")).unwrap(), Input::Text("hello".to_owned()));
        let err = parse("{", Some("application/json")).unwrap_err();
        assert_eq!(err.code, ActorInputErrorCode::ParseFailed);
        assert_eq!(err.to_string(), "The input in test is not valid JSON.");
    }

    #[test]
    fn input_values_and_schema_defaults_golden() {
        let cases: Vec<Value> = serde_json::from_str(include_str!("../conformance/golden/input_values.json")).unwrap();
        for case in cases {
            let value = Bytes::from(case["value"].as_str().unwrap().to_owned());
            let parsed = parse_input(value, case["contentType"].as_str(), "test").unwrap();
            let expected = &case["expected"];
            match parsed {
                Input::Binary(bytes) => {
                    assert_eq!(expected["binary"], String::from_utf8_lossy(&bytes).as_ref(), "{case}")
                }
                Input::Text(text) => assert_eq!(expected["value"], text, "{case}"),
                Input::Json(json) => assert_eq!(expected["value"], json, "{case}"),
            }
        }
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("../conformance/golden/schema_defaults.json")).unwrap();
        for case in cases {
            let merged = apply_defaults(case["input"].as_object().unwrap().clone(), &case["schema"]);
            assert_eq!(Value::Object(merged), case["expected"], "{case}");
        }
    }

    #[tokio::test]
    async fn input_files_in_the_working_directory() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read_input_file(dir.path(), "working directory", "INPUT").await.unwrap(), None);

        std::fs::write(dir.path().join("INPUT.json"), r#"{"a":1}"#).unwrap();
        assert_eq!(
            read_input_file(dir.path(), "working directory", "INPUT").await.unwrap(),
            Some(Input::Json(json!({"a": 1})))
        );

        std::fs::write(dir.path().join("INPUT"), "x").unwrap();
        let Err(GetInputError::Input(err)) = read_input_file(dir.path(), "working directory", "INPUT").await else {
            panic!("an input error")
        };
        assert_eq!(err.code, ActorInputErrorCode::MultipleFiles);
        assert_eq!(
            err.to_string(),
            r#"Found multiple input files in the working directory: "INPUT", "INPUT.json". Keep only one of them."#
        );
    }

    /// A malformed `actor.json` or schema file fails, as `JSON.parse` throws in JS; a `null`
    /// input is no schema, as `typeof null === 'object'` returns it in JS.
    #[test]
    fn a_malformed_schema_file_fails() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(".actor")).unwrap();
        std::fs::write(dir.path().join(".actor/actor.json"), "{ not json").unwrap();
        let err = read_input_schema(dir.path()).unwrap_err();
        assert_eq!(err.code, ActorInputErrorCode::ParseFailed);
        assert!(err.to_string().contains("actor.json is not valid JSON"), "{err}");

        std::fs::write(dir.path().join(".actor/actor.json"), r#"{"input": null}"#).unwrap();
        assert_eq!(read_input_schema(dir.path()).unwrap(), InputSchema::Missing);

        std::fs::write(dir.path().join(".actor/actor.json"), "{}").unwrap();
        std::fs::write(dir.path().join("INPUT_SCHEMA.json"), "[1,").unwrap();
        assert!(read_input_schema(dir.path()).is_err(), "a default path that exists is parsed");
        std::fs::write(dir.path().join("INPUT_SCHEMA.json"), "false").unwrap();
        assert_eq!(read_input_schema(dir.path()).unwrap(), InputSchema::NotDefined, "a falsy schema is skipped");
    }

    #[test]
    fn schema_defaults_fill_in_top_level_fields() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read_input_schema(dir.path()).unwrap(), InputSchema::NotDefined);

        std::fs::create_dir(dir.path().join(".actor")).unwrap();
        std::fs::write(dir.path().join(".actor/actor.json"), r#"{"input": "./input_schema.json"}"#).unwrap();
        assert_eq!(read_input_schema(dir.path()).unwrap(), InputSchema::Missing);

        let schema = json!({ "properties": {
            "maxPages": { "type": "integer", "default": 10 },
            "start": { "type": "string", "default": "https://crawlee.dev" },
            "nested": { "type": "object", "default": { "a": 1 } },
            "noDefault": { "type": "string" },
        }});
        std::fs::write(dir.path().join(".actor/input_schema.json"), schema.to_string()).unwrap();
        let InputSchema::Found(found) = read_input_schema(dir.path()).unwrap() else { panic!() };
        let input = json!({ "start": "https://apify.com", "nested": { "b": 2 } });
        let merged = apply_defaults(input.as_object().unwrap().clone(), &found);
        assert_eq!(
            Value::Object(merged),
            json!({ "maxPages": 10, "start": "https://apify.com", "nested": { "b": 2 } }),
            "only top-level defaults"
        );
    }
}
