//! Allocation-light validation of plain JSON stream records. False delegates to Python.
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyInt, PyList, PyString, PyTuple};
use std::collections::HashMap;

/// Public validation includes the domain rules for noncanonical representations.
#[pyclass(module = "pydis.codec")]
pub struct Stream;

#[pymethods]
impl Stream {
    #[staticmethod]
    fn validate(py: Python<'_>, records: &Bound<'_, PyAny>) -> PyResult<()> {
        if valid_stream(records) {
            return Ok(());
        }
        py.import("pydis.plugins.llm.accumulator")?
            .getattr("ResponseAccumulator")?
            .call_method1("_validate", (records,))?;
        Ok(())
    }

    #[staticmethod]
    fn valid(py: Python<'_>, records: &Bound<'_, PyAny>) -> PyResult<bool> {
        match Self::validate(py, records) {
            Ok(()) => Ok(true),
            Err(error)
                if error.is_instance_of::<pyo3::exceptions::PyTypeError>(py)
                    || error.is_instance_of::<pyo3::exceptions::PyValueError>(py)
                    || error.is_instance_of::<pyo3::exceptions::PyKeyError>(py) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }
}

const LIMIT: i64 = 9007199254740991;
type Check<T> = Result<T, ()>;
pub(crate) fn get<'py>(d: &Bound<'py, PyDict>, k: &str) -> Check<Bound<'py, PyAny>> {
    d.get_item(k).map_err(|_| ())?.ok_or(())
}
pub(crate) fn text(v: &Bound<'_, PyAny>, nonempty: bool) -> Check<String> {
    if !v.is_exact_instance_of::<PyString>() {
        return Err(());
    }
    let s = v.extract::<String>().map_err(|_| ())?;
    if nonempty && s.is_empty() {
        return Err(());
    }
    Ok(s)
}
pub(crate) fn integer(v: &Bound<'_, PyAny>, min: i64) -> Check<i64> {
    if !v.is_exact_instance_of::<PyInt>() {
        return Err(());
    }
    let n = v.extract::<i64>().map_err(|_| ())?;
    if n < min || n > LIMIT {
        return Err(());
    }
    Ok(n)
}
pub(crate) fn fields(d: &Bound<'_, PyDict>, required: &[&str], optional: &[&str]) -> Check<()> {
    for name in required {
        get(d, name)?;
    }
    for (key, _) in d.iter() {
        let key = text(&key, false)?;
        if !required.contains(&key.as_str()) && !optional.contains(&key.as_str()) {
            return Err(());
        }
    }
    Ok(())
}
pub(crate) fn dict<'a, 'py>(v: &'a Bound<'py, PyAny>) -> Check<&'a Bound<'py, PyDict>> {
    if !v.is_exact_instance_of::<PyDict>() {
        return Err(());
    }
    v.cast::<PyDict>().map_err(|_| ())
}
pub(crate) fn array<'py>(v: &Bound<'py, PyAny>) -> Check<Vec<Bound<'py, PyAny>>> {
    if !v.is_exact_instance_of::<PyList>() && !v.is_exact_instance_of::<PyTuple>() {
        return Err(());
    }
    if let Ok(l) = v.cast::<PyList>() {
        return Ok(l.iter().collect());
    }
    if let Ok(l) = v.cast::<PyTuple>() {
        return Ok(l.iter().collect());
    }
    Err(())
}
pub(crate) fn optional_text(d: &Bound<'_, PyDict>, name: &str, nonempty: bool) -> Check<()> {
    if let Some(v) = d.get_item(name).map_err(|_| ())? {
        if !v.is_none() {
            text(&v, nonempty)?;
        }
    }
    Ok(())
}
pub(crate) fn item(v: &Bound<'_, PyAny>) -> Check<String> {
    let d = dict(v)?;
    let kind = text(&get(d, "type")?, false)?;
    match kind.as_str() {
        "message" => {
            fields(d, &["type", "role", "content"], &[])?;
            if text(&get(d, "role")?, false)? != "assistant" {
                return Err(());
            }
            text(&get(d, "content")?, false)?;
        }
        "function_call" => {
            fields(d, &["type", "call_id", "name", "arguments"], &[])?;
            text(&get(d, "call_id")?, true)?;
            text(&get(d, "name")?, true)?;
            text(&get(d, "arguments")?, false)?;
        }
        "reasoning" => {
            fields(
                d,
                &["type", "summary"],
                &["content", "id", "encrypted_content"],
            )?;
            optional_text(d, "id", false)?;
            optional_text(d, "encrypted_content", false)?;
            for (key, kind) in [("summary", "summary_text"), ("content", "reasoning_text")] {
                if let Some(parts) = d.get_item(key).map_err(|_| ())? {
                    for part in array(&parts)? {
                        let p = dict(&part)?;
                        fields(p, &["type", "text"], &[])?;
                        if text(&get(p, "type")?, false)? != kind {
                            return Err(());
                        }
                        text(&get(p, "text")?, false)?;
                    }
                }
            }
        }
        _ => return Err(()),
    }
    Ok(kind)
}
fn validate(records: &Bound<'_, PyAny>) -> Check<()> {
    let mut positions: HashMap<i64, (String, String)> = HashMap::new();
    let mut identities = HashMap::new();
    for record in array(records)? {
        let r = dict(&record)?;
        let update = get(r, "update")?;
        let u = dict(&update)?;
        let ty = text(&get(u, "type")?, false)?;
        let delta = matches!(
            ty.as_str(),
            "TextDelta" | "ReasoningDelta" | "ToolArgumentsDelta"
        );
        if delta {
            fields(r, &["time0", "update", "dt", "texts"], &[])?;
            let mut time = integer(&get(r, "time0")?, -LIMIT)?;
            let texts = array(&get(r, "texts")?)?;
            let gaps = array(&get(r, "dt")?)?;
            if texts.is_empty() || gaps.len() != texts.len() - 1 {
                return Err(());
            }
            for value in texts {
                text(&value, false)?;
            }
            for gap in gaps {
                time += integer(&gap, -LIMIT)?;
                if !(-LIMIT..=LIMIT).contains(&time) {
                    return Err(());
                }
            }
        } else {
            fields(r, &["time", "update"], &[])?;
            integer(&get(r, "time")?, -LIMIT)?;
        }
        let kind = match ty.as_str() {
            "TextDelta" | "ReasoningDelta" => {
                let optional = if ty == "TextDelta" {
                    &["content_index"][..]
                } else {
                    &["content_index", "summary"][..]
                };
                fields(u, &["type", "item_id", "output_index"], optional)?;
                if let Some(v) = u.get_item("content_index").map_err(|_| ())? {
                    integer(&v, 0)?;
                }
                if let Some(v) = u.get_item("summary").map_err(|_| ())? {
                    if !v.is_exact_instance_of::<PyBool>() {
                        return Err(());
                    }
                }
                if ty == "TextDelta" {
                    "message".to_owned()
                } else {
                    "reasoning".to_owned()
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
                    "function_call".to_owned()
                } else {
                    let k = text(&get(u, "kind")?, false)?;
                    if !["message", "reasoning", "function_call"].contains(&k.as_str()) {
                        return Err(());
                    }
                    k
                }
            }
            "ItemFinished" => {
                fields(u, &["type", "item_id", "output_index", "item"], &[])?;
                item(&get(u, "item")?)?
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
                integer(&get(u, "input_tokens")?, 0)?;
                integer(&get(u, "output_tokens")?, 0)?;
                for key in [
                    "total_tokens",
                    "cache_read_tokens",
                    "cache_write_tokens",
                    "reasoning_tokens",
                ] {
                    if let Some(v) = u.get_item(key).map_err(|_| ())? {
                        if !v.is_none() {
                            integer(&v, 0)?;
                        }
                    }
                }
                continue;
            }
            "ResponseFinished" => {
                fields(u, &["type"], &["reason", "detail"])?;
                if let Some(v) = u.get_item("reason").map_err(|_| ())? {
                    if !["stop", "tool-calls", "max-tokens", "aborted", "error"]
                        .contains(&text(&v, false)?.as_str())
                    {
                        return Err(());
                    }
                }
                optional_text(u, "detail", false)?;
                continue;
            }
            _ => return Err(()),
        };
        let id = text(&get(u, "item_id")?, true)?;
        let index = integer(&get(u, "output_index")?, 0)?;
        if let Some((old_id, old_kind)) = positions.get(&index) {
            if old_id != &id || old_kind != &kind {
                return Err(());
            }
        }
        if let Some(old_index) = identities.get(&id) {
            if *old_index != index {
                return Err(());
            }
        }
        positions.insert(index, (id.clone(), kind));
        identities.insert(id, index);
    }
    Ok(())
}
pub fn valid_stream(records: &Bound<'_, PyAny>) -> bool {
    validate(records).is_ok()
}
