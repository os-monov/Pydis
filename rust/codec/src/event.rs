//! Fast acceptance of canonical event payloads, never a replacement error path.
//! Noncanonical/defaulted shapes use the Python constructors for normalization.
use crate::stream::{array, dict, fields, get, integer, item, text, valid_stream};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict};
use std::collections::HashSet;

fn position(d: &Bound<'_, PyDict>) -> Result<(), ()> {
    match (
        d.get_item("turn").map_err(|_| ())?,
        d.get_item("step").map_err(|_| ())?,
    ) {
        (None, None) => Ok(()),
        (Some(turn), Some(step)) => {
            integer(&turn, 1)?;
            integer(&step, 1)?;
            Ok(())
        }
        _ => Err(()),
    }
}

fn message(d: &Bound<'_, PyDict>, role: &str) -> Result<(), ()> {
    fields(d, &["id", "role", "source", "items"], &[])?;
    text(&get(d, "id")?, true)?;
    if text(&get(d, "role")?, false)? != role {
        return Err(());
    }
    let source = get(d, "source")?;
    let source = dict(&source)?;
    let kind = match role {
        "assistant" => "model",
        "tool" => "tool",
        "system" => "system-prompt",
        "user" => "user",
        _ => return Err(()),
    };
    if text(&get(source, "kind")?, false)? != kind {
        return Err(());
    }
    match role {
        "assistant" => {
            fields(source, &["kind", "model"], &["provider"])?;
            text(&get(source, "model")?, true)?;
            if let Some(v) = source.get_item("provider").map_err(|_| ())? {
                text(&v, true)?;
            }
        }
        "tool" => {
            fields(source, &["kind", "call_id"], &[])?;
            text(&get(source, "call_id")?, true)?;
        }
        _ => fields(source, &["kind"], &[])?,
    }
    let items = array(&get(d, "items")?)?;
    if matches!(role, "user" | "tool") && items.len() != 1 {
        return Err(());
    }
    let mut calls = HashSet::new();
    for value in items {
        let value = dict(&value)?;
        if role == "assistant" {
            let kind = item(value.as_any())?;
            if kind == "function_call" && !calls.insert(text(&get(value, "call_id")?, true)?) {
                return Err(());
            }
            if kind == "reasoning" {
                // The canonical serializer joins text segments and omits empty
                // content and None IDs; only skip it when nothing would change.
                for key in ["summary", "content"] {
                    if let Some(parts) = value.get_item(key).map_err(|_| ())? {
                        let parts = array(&parts)?;
                        if parts.len() > 1 || (key == "content" && parts.is_empty()) {
                            return Err(());
                        }
                        if let Some(part) = parts.first() {
                            text(&get(dict(part)?, "text")?, true)?;
                        }
                    }
                }
                for key in ["id", "encrypted_content"] {
                    if let Some(v) = value.get_item(key).map_err(|_| ())? {
                        text(&v, false)?;
                    }
                }
            }
        } else if role == "tool" {
            fields(value, &["type", "call_id", "output"], &[])?;
            if text(&get(value, "type")?, false)? != "function_call_output"
                || text(&get(value, "call_id")?, true)? != text(&get(source, "call_id")?, true)?
            {
                return Err(());
            }
            text(&get(value, "output")?, false)?;
        } else {
            fields(value, &["type", "role", "content"], &[])?;
            if text(&get(value, "type")?, false)? != "message"
                || text(&get(value, "role")?, false)? != role
            {
                return Err(());
            }
            text(&get(value, "content")?, false)?;
        }
    }
    Ok(())
}

fn validate(kind: &str, value: &Bound<'_, PyAny>) -> Result<(), ()> {
    let d = dict(value)?;
    position(d)?;
    match kind {
        "system/message" | "user/message" => {
            fields(d, &["message"], &["turn", "step"])?;
            message(
                dict(&get(d, "message")?)?,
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
            let m = get(d, "message")?;
            message(dict(&m)?, "assistant")?;
            text(&get(d, "generation_id")?, true)?;
            if !valid_stream(&get(d, "stream")?) {
                return Err(());
            }
            let finish = get(d, "finish")?;
            let finish = dict(&finish)?;
            fields(finish, &["reason", "detail"], &[])?;
            // Cancellation/error normalization remains on the canonical path.
            if !["stop", "tool-calls"].contains(&text(&get(finish, "reason")?, false)?.as_str()) {
                return Err(());
            }
            let detail = get(finish, "detail")?;
            if !detail.is_none() {
                text(&detail, false)?;
            }
            if let Some(usage) = d.get_item("usage").map_err(|_| ())? {
                let usage = dict(&usage)?;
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
                for (key, value) in usage.iter() {
                    if !value.is_none()
                        || ["input_tokens", "output_tokens"].contains(&text(&key, false)?.as_str())
                    {
                        integer(&value, 0)?;
                    }
                }
            }
        }
        "assistant/attempt" => {
            fields(d, &["generation_id", "stream"], &["turn", "step"])?;
            text(&get(d, "generation_id")?, true)?;
            if !valid_stream(&get(d, "stream")?) {
                return Err(());
            }
        }
        "tool/call" => {
            fields(
                d,
                &["call_id", "name", "arguments"],
                &["turn", "step", "assistant_seq"],
            )?;
            text(&get(d, "call_id")?, true)?;
            text(&get(d, "name")?, true)?;
            text(&get(d, "arguments")?, false)?;
            if let Some(v) = d.get_item("assistant_seq").map_err(|_| ())? {
                integer(&v, 0)?;
            }
        }
        "tool/result" => {
            fields(
                d,
                &["message", "call_seq", "is_error"],
                &["turn", "step", "error"],
            )?;
            message(dict(&get(d, "message")?)?, "tool")?;
            integer(&get(d, "call_seq")?, 0)?;
            let error = get(d, "is_error")?;
            if !error.is_exact_instance_of::<PyBool>() {
                return Err(());
            }
            if let Some(identity) = d.get_item("error").map_err(|_| ())? {
                if !error.extract::<bool>().map_err(|_| ())? {
                    return Err(());
                }
                let identity = dict(&identity)?;
                fields(identity, &["name", "code"], &[])?;
                text(&get(identity, "name")?, true)?;
                text(&get(identity, "code")?, true)?;
            }
        }
        _ => return Err(()),
    }
    Ok(())
}

pub fn valid_event(kind: &str, value: &Bound<'_, PyAny>) -> bool {
    validate(kind, value).is_ok()
}
