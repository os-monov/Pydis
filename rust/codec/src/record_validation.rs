//! Same conservative event/stream acceptance rules, operating on Rust values.
use crate::records::{Map, Value};
use std::collections::{HashMap, HashSet};
type Object = Map;
type Check<T> = Result<T, ()>;
const LIMIT: i64 = 9007199254740991;
fn get<'a>(d: &'a Object, k: &str) -> Check<&'a Value> {
    d.get(k).ok_or(())
}
fn dict(v: &Value) -> Check<&Object> {
    v.as_object().ok_or(())
}
fn array(v: &Value) -> Check<&Vec<Value>> {
    v.as_array().ok_or(())
}
fn text(v: &Value, nonempty: bool) -> Check<&str> {
    let s = v.as_str().ok_or(())?;
    if nonempty && s.is_empty() {
        Err(())
    } else {
        Ok(s)
    }
}
fn integer(v: &Value, min: i64) -> Check<i64> {
    let n = v.as_i64().ok_or(())?;
    if n < min || n > LIMIT {
        Err(())
    } else {
        Ok(n)
    }
}
fn fields(d: &Object, required: &[&str], optional: &[&str]) -> Check<()> {
    if required.iter().any(|k| !d.contains_key(*k))
        || d.keys()
            .any(|k| !required.contains(&k.as_str()) && !optional.contains(&k.as_str()))
    {
        return Err(());
    }
    Ok(())
}
fn optional_text(d: &Object, key: &str, nonempty: bool) -> Check<()> {
    if let Some(v) = d.get(key) {
        if !v.is_null() {
            text(v, nonempty)?;
        }
    }
    Ok(())
}
fn item(v: &Value) -> Check<&str> {
    let d = dict(v)?;
    let kind = text(get(d, "type")?, false)?;
    match kind {
        "message" => {
            fields(d, &["type", "role", "content"], &[])?;
            if text(get(d, "role")?, false)? != "assistant" {
                return Err(());
            }
            text(get(d, "content")?, false)?;
        }
        "function_call" => {
            fields(d, &["type", "call_id", "name", "arguments"], &[])?;
            text(get(d, "call_id")?, true)?;
            text(get(d, "name")?, true)?;
            text(get(d, "arguments")?, false)?;
        }
        "reasoning" => {
            fields(
                d,
                &["type", "summary"],
                &["content", "id", "encrypted_content"],
            )?;
            optional_text(d, "id", false)?;
            optional_text(d, "encrypted_content", false)?;
            for (key, expected) in [("summary", "summary_text"), ("content", "reasoning_text")] {
                if let Some(parts) = d.get(key) {
                    for part in array(parts)? {
                        let p = dict(part)?;
                        fields(p, &["type", "text"], &[])?;
                        if text(get(p, "type")?, false)? != expected {
                            return Err(());
                        }
                        text(get(p, "text")?, false)?;
                    }
                }
            }
        }
        _ => return Err(()),
    }
    Ok(kind)
}
fn stream(records: &Value) -> Check<()> {
    let mut positions: HashMap<i64, (&str, &str)> = HashMap::new();
    let mut identities = HashMap::new();
    for record in array(records)? {
        let r = dict(record)?;
        let u = dict(get(r, "update")?)?;
        let ty = text(get(u, "type")?, false)?;
        let delta = matches!(ty, "TextDelta" | "ReasoningDelta" | "ToolArgumentsDelta");
        if delta {
            fields(r, &["time0", "update", "dt", "texts"], &[])?;
            let mut time = integer(get(r, "time0")?, -LIMIT)?;
            let texts = array(get(r, "texts")?)?;
            let gaps = array(get(r, "dt")?)?;
            if texts.is_empty() || gaps.len() != texts.len() - 1 {
                return Err(());
            }
            for value in texts {
                text(value, false)?;
            }
            for gap in gaps {
                time += integer(gap, -LIMIT)?;
                if !(-LIMIT..=LIMIT).contains(&time) {
                    return Err(());
                }
            }
        } else {
            fields(r, &["time", "update"], &[])?;
            integer(get(r, "time")?, -LIMIT)?;
        }
        let kind = match ty {
            "TextDelta" | "ReasoningDelta" => {
                let optional = if ty == "TextDelta" {
                    &["content_index"][..]
                } else {
                    &["content_index", "summary"][..]
                };
                fields(u, &["type", "item_id", "output_index"], optional)?;
                if let Some(v) = u.get("content_index") {
                    integer(v, 0)?;
                }
                if let Some(v) = u.get("summary") {
                    v.as_bool().ok_or(())?;
                }
                if ty == "TextDelta" {
                    "message"
                } else {
                    "reasoning"
                }
            }
            "ToolArgumentsDelta" | "ItemStarted" => {
                let required = if delta {
                    &["type", "item_id", "output_index"][..]
                } else {
                    &["type", "item_id", "output_index", "kind"][..]
                };
                fields(u, required, &["call_id", "name"])?;
                optional_text(u, "call_id", true)?;
                optional_text(u, "name", true)?;
                if delta {
                    "function_call"
                } else {
                    let k = text(get(u, "kind")?, false)?;
                    if !["message", "reasoning", "function_call"].contains(&k) {
                        return Err(());
                    }
                    k
                }
            }
            "ItemFinished" => {
                fields(u, &["type", "item_id", "output_index", "item"], &[])?;
                item(get(u, "item")?)?
            }
            "TokenUsage" => {
                fields(
                    u,
                    &["type", "input_tokens", "output_tokens"],
                    &[
                        "total_tokens",
                        "cache_read_tokens",
                        "cache_write_tokens",
                        "reasoning_tokens",
                    ],
                )?;
                integer(get(u, "input_tokens")?, 0)?;
                integer(get(u, "output_tokens")?, 0)?;
                for key in [
                    "total_tokens",
                    "cache_read_tokens",
                    "cache_write_tokens",
                    "reasoning_tokens",
                ] {
                    if let Some(v) = u.get(key) {
                        if !v.is_null() {
                            integer(v, 0)?;
                        }
                    }
                }
                continue;
            }
            "ResponseFinished" => {
                fields(u, &["type"], &["reason", "detail"])?;
                if let Some(v) = u.get("reason") {
                    if !["stop", "tool-calls", "max-tokens", "aborted", "error"]
                        .contains(&text(v, false)?)
                    {
                        return Err(());
                    }
                }
                optional_text(u, "detail", false)?;
                continue;
            }
            _ => return Err(()),
        };
        let id = text(get(u, "item_id")?, true)?;
        let index = integer(get(u, "output_index")?, 0)?;
        if let Some((old_id, old_kind)) = positions.get(&index) {
            if *old_id != id || *old_kind != kind {
                return Err(());
            }
        }
        if let Some(old_index) = identities.get(id) {
            if *old_index != index {
                return Err(());
            }
        }
        positions.insert(index, (id, kind));
        identities.insert(id, index);
    }
    Ok(())
}
fn position(d: &Object) -> Check<()> {
    match (d.get("turn"), d.get("step")) {
        (None, None) => Ok(()),
        (Some(turn), Some(step)) => {
            integer(turn, 1)?;
            integer(step, 1)?;
            Ok(())
        }
        _ => Err(()),
    }
}
fn message(d: &Object, role: &str) -> Check<()> {
    fields(d, &["id", "role", "source", "items"], &[])?;
    text(get(d, "id")?, true)?;
    if text(get(d, "role")?, false)? != role {
        return Err(());
    }
    let source = dict(get(d, "source")?)?;
    let kind = match role {
        "assistant" => "model",
        "tool" => "tool",
        "system" => "system-prompt",
        "user" => "user",
        _ => return Err(()),
    };
    if text(get(source, "kind")?, false)? != kind {
        return Err(());
    }
    match role {
        "assistant" => {
            fields(source, &["kind", "model"], &["provider"])?;
            text(get(source, "model")?, true)?;
            if let Some(v) = source.get("provider") {
                text(v, true)?;
            }
        }
        "tool" => {
            fields(source, &["kind", "call_id"], &[])?;
            text(get(source, "call_id")?, true)?;
        }
        _ => fields(source, &["kind"], &[])?,
    }
    let items = array(get(d, "items")?)?;
    if matches!(role, "user" | "tool") && items.len() != 1 {
        return Err(());
    }
    let mut calls = HashSet::new();
    for value in items {
        let value_obj = dict(value)?;
        if role == "assistant" {
            let kind = item(value)?;
            if kind == "function_call" && !calls.insert(text(get(value_obj, "call_id")?, true)?) {
                return Err(());
            }
            if kind == "reasoning" {
                for key in ["summary", "content"] {
                    if let Some(parts) = value_obj.get(key) {
                        let parts = array(parts)?;
                        if parts.len() > 1 || (key == "content" && parts.is_empty()) {
                            return Err(());
                        }
                        if let Some(part) = parts.first() {
                            text(get(dict(part)?, "text")?, true)?;
                        }
                    }
                }
                for key in ["id", "encrypted_content"] {
                    if let Some(v) = value_obj.get(key) {
                        text(v, false)?;
                    }
                }
            }
        } else if role == "tool" {
            fields(value_obj, &["type", "call_id", "output"], &[])?;
            if text(get(value_obj, "type")?, false)? != "function_call_output"
                || text(get(value_obj, "call_id")?, true)? != text(get(source, "call_id")?, true)?
            {
                return Err(());
            }
            text(get(value_obj, "output")?, false)?;
        } else {
            fields(value_obj, &["type", "role", "content"], &[])?;
            if text(get(value_obj, "type")?, false)? != "message"
                || text(get(value_obj, "role")?, false)? != role
            {
                return Err(());
            }
            text(get(value_obj, "content")?, false)?;
        }
    }
    Ok(())
}
fn validate(kind: &str, value: &Value) -> Check<()> {
    let d = dict(value)?;
    // Lifecycle markers have an unrestricted JSON payload in the Python API.
    if matches!(kind, "turn/start" | "turn/end" | "step/start" | "step/end") {
        return Ok(());
    }
    position(d)?;
    match kind {
        "system/message" | "user/message" => {
            fields(d, &["message"], &["turn", "step"])?;
            message(
                dict(get(d, "message")?)?,
                if kind == "system/message" {
                    "system"
                } else {
                    "user"
                },
            )?;
        }
        "assistant/message" => {
            fields(
                d,
                &["message", "generation_id", "stream", "finish"],
                &["turn", "step", "usage"],
            )?;
            message(dict(get(d, "message")?)?, "assistant")?;
            text(get(d, "generation_id")?, true)?;
            stream(get(d, "stream")?)?;
            let finish = dict(get(d, "finish")?)?;
            fields(finish, &["reason", "detail"], &[])?;
            if !["stop", "tool-calls"].contains(&text(get(finish, "reason")?, false)?) {
                return Err(());
            }
            if !get(finish, "detail")?.is_null() {
                text(get(finish, "detail")?, false)?;
            }
            if let Some(usage) = d.get("usage") {
                let usage = dict(usage)?;
                fields(
                    usage,
                    &[
                        "input_tokens",
                        "output_tokens",
                        "total_tokens",
                        "cache_read_tokens",
                        "cache_write_tokens",
                        "reasoning_tokens",
                    ],
                    &[],
                )?;
                for (key, value) in usage {
                    if !value.is_null() || ["input_tokens", "output_tokens"].contains(&key.as_str())
                    {
                        integer(value, 0)?;
                    }
                }
            }
        }
        "assistant/attempt" => {
            fields(d, &["generation_id", "stream"], &["turn", "step"])?;
            text(get(d, "generation_id")?, true)?;
            stream(get(d, "stream")?)?;
        }
        "tool/call" => {
            fields(
                d,
                &["call_id", "name", "arguments"],
                &["turn", "step", "assistant_seq"],
            )?;
            text(get(d, "call_id")?, true)?;
            text(get(d, "name")?, true)?;
            text(get(d, "arguments")?, false)?;
            if let Some(v) = d.get("assistant_seq") {
                integer(v, 0)?;
            }
        }
        "tool/result" => {
            fields(
                d,
                &["message", "call_seq", "is_error"],
                &["turn", "step", "error"],
            )?;
            message(dict(get(d, "message")?)?, "tool")?;
            integer(get(d, "call_seq")?, 0)?;
            let error = get(d, "is_error")?.as_bool().ok_or(())?;
            if let Some(identity) = d.get("error") {
                if !error {
                    return Err(());
                }
                let identity = dict(identity)?;
                fields(identity, &["name", "code"], &[])?;
                text(get(identity, "name")?, true)?;
                text(get(identity, "code")?, true)?;
            }
        }
        _ => return Err(()),
    }
    Ok(())
}
pub fn valid(kind: &str, value: &Value) -> bool {
    validate(kind, value).is_ok()
}
