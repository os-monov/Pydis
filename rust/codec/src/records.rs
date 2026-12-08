//! Rust-owned JSON history. Python materializes only accessed payload fields.
use crate::record_validation;
use pyo3::exceptions::{PyKeyError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::Number;
use std::{collections::HashMap, fmt};

const LIMIT: i64 = 9007199254740991;
// Event objects have a handful of fields. A small ordered vector avoids a hash
// table allocation for every nested object and preserves saved field order.
#[derive(PartialEq)]
pub(crate) struct Map(Vec<(String, Value)>);
impl Map {
    fn new() -> Self {
        Self(Vec::new())
    }
    pub(crate) fn get(&self, key: &str) -> Option<&Value> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
    fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
        self.0.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v)
    }
    pub(crate) fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }
    fn insert(&mut self, key: String, value: Value) {
        self.0.push((key, value));
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    pub(crate) fn keys(&self) -> impl ExactSizeIterator<Item = &String> {
        self.0.iter().map(|(k, _)| k)
    }
}
impl<'a> IntoIterator for &'a Map {
    type Item = (&'a String, &'a Value);
    type IntoIter = std::iter::Map<
        std::slice::Iter<'a, (String, Value)>,
        fn(&(String, Value)) -> (&String, &Value),
    >;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter().map(|(k, v)| (k, v))
    }
}
#[derive(PartialEq, Default)]
pub(crate) enum Value {
    #[default]
    Null,
    Bool(bool),
    Number(Number),
    String(String),
    Array(Vec<Value>),
    Object(Map),
}
impl Value {
    pub(crate) fn as_object(&self) -> Option<&Map> {
        if let Self::Object(v) = self {
            Some(v)
        } else {
            None
        }
    }
    fn as_object_mut(&mut self) -> Option<&mut Map> {
        if let Self::Object(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub(crate) fn as_array(&self) -> Option<&Vec<Value>> {
        if let Self::Array(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub(crate) fn as_str(&self) -> Option<&str> {
        if let Self::String(v) = self {
            Some(v)
        } else {
            None
        }
    }
    pub(crate) fn as_i64(&self) -> Option<i64> {
        if let Self::Number(v) = self {
            v.as_i64()
        } else {
            None
        }
    }
    pub(crate) fn as_bool(&self) -> Option<bool> {
        if let Self::Bool(v) = self {
            Some(*v)
        } else {
            None
        }
    }
    pub(crate) fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
    fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}
struct Strict;
impl<'de> DeserializeSeed<'de> for Strict {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        d.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for Strict {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("lossless JSON value")
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Value, E> {
        if !(-LIMIT..=LIMIT).contains(&v) {
            return Err(E::custom("unsafe integer"));
        }
        Ok(Value::Number(v.into()))
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Value, E> {
        if v > LIMIT as u64 {
            return Err(E::custom("unsafe integer"));
        }
        Ok(Value::Number(v.into()))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Value, E> {
        if !v.is_finite() || (v == 0.0 && v.is_sign_negative()) || v.abs() >= (LIMIT as f64 + 1.0) {
            return Err(E::custom("canonical number path required"));
        }
        Ok(Value::Number(
            Number::from_f64(v).ok_or_else(|| E::custom("nonfinite number"))?,
        ))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.into()))
    }
    fn visit_string<E: de::Error>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(v) = seq.next_element_seed(Strict)? {
            values.push(v);
        }
        Ok(Value::Array(values))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut values = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            // Bound linear lookup work; unusually wide objects use the general
            // decoder, which has hash-table-backed dictionaries.
            if values.len() == 32 {
                return Err(de::Error::custom("wide object requires canonical decoder"));
            }
            if values.contains_key(&key) {
                return Err(de::Error::custom("duplicate key"));
            }
            values.insert(key, map.next_value_seed(Strict)?);
        }
        Ok(Value::Object(values))
    }
}

fn python(py: Python<'_>, value: &Value, frozen: bool) -> PyResult<Py<PyAny>> {
    Ok(match value {
        Value::Null => py.None(),
        Value::Bool(v) => v.into_pyobject(py)?.to_owned().into_any().unbind(),
        Value::Number(v) => {
            if let Some(i) = v.as_i64() {
                i.into_pyobject(py)?.into_any().unbind()
            } else {
                v.as_f64().unwrap().into_pyobject(py)?.into_any().unbind()
            }
        }
        Value::String(v) => v.into_pyobject(py)?.into_any().unbind(),
        Value::Array(values) => {
            let entries = values
                .iter()
                .map(|v| python(py, v, frozen))
                .collect::<PyResult<Vec<_>>>()?;
            if frozen {
                PyTuple::new(py, entries)?.into_any().unbind()
            } else {
                PyList::new(py, entries)?.into_any().unbind()
            }
        }
        Value::Object(values) => {
            let result = PyDict::new(py);
            for (key, value) in values {
                result.set_item(key, python(py, value, frozen)?)?;
            }
            if frozen {
                unsafe {
                    Py::from_owned_ptr_or_err(py, pyo3::ffi::PyDictProxy_New(result.as_ptr()))?
                }
            } else {
                result.into_any().unbind()
            }
        }
    })
}

#[pyclass(module = "pydis.codec")]
pub struct Payload {
    kind: String,
    values: Map,
    // This cache only receives recursively immutable JSON values made here.
    // No callers can insert a Python object or create an ownership cycle.
    cache: HashMap<String, Py<PyAny>>,
}
impl Payload {
    fn field(&mut self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyAny>>> {
        if let Some(value) = self.cache.get(key) {
            return Ok(Some(value.clone_ref(py)));
        }
        let Some(value) = self.values.get(key) else {
            return Ok(None);
        };
        let value = python(py, value, true)?;
        self.cache.insert(key.to_owned(), value.clone_ref(py));
        Ok(Some(value))
    }
    fn materialized(&mut self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let result = PyDict::new(py);
        for key in self.values.keys().cloned().collect::<Vec<_>>() {
            result.set_item(&key, self.field(py, &key)?.unwrap())?;
        }
        Ok(result.unbind())
    }
}
#[pymethods]
impl Payload {
    #[staticmethod]
    fn freeze(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        crate::freeze(py, value, &mut std::collections::HashSet::new(), 0)
    }
    #[staticmethod]
    fn _accepts(kind: &str, value: &Bound<'_, PyAny>) -> bool {
        crate::event::valid_event(kind, value)
    }
    fn matches(&self, kind: &str) -> bool {
        self.kind == kind
    }
    fn __len__(&self) -> usize {
        self.values.len()
    }
    fn __contains__(&self, key: &Bound<'_, PyAny>) -> PyResult<bool> {
        key.hash()?;
        Ok(key
            .extract::<String>()
            .ok()
            .is_some_and(|key| self.values.contains_key(&key)))
    }
    fn __getitem__(&mut self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        key.hash()?;
        if let Ok(name) = key.extract::<String>() {
            if let Some(value) = self.field(py, &name)? {
                return Ok(value);
            }
        }
        Err(PyKeyError::new_err(key.clone().unbind()))
    }
    #[pyo3(signature=(key, default=None))]
    fn get(
        &mut self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        default: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        key.hash()?;
        if let Ok(name) = key.extract::<String>() {
            if let Some(value) = self.field(py, &name)? {
                return Ok(value);
            }
        }
        Ok(default.unwrap_or_else(|| py.None()))
    }
    fn __iter__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        PyTuple::new(py, self.values.keys())?
            .call_method0("__iter__")
            .map(Bound::unbind)
    }
    fn keys(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(PyTuple::new(py, self.values.keys())?.into_any().unbind())
    }
    fn items(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.materialized(py)?
            .bind(py)
            .call_method0("items")
            .map(Bound::unbind)
    }
    fn values(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.materialized(py)?
            .bind(py)
            .call_method0("values")
            .map(Bound::unbind)
    }
    fn __repr__(&mut self, py: Python<'_>) -> PyResult<String> {
        Ok(format!(
            "Payload({})",
            self.materialized(py)?.bind(py).repr()?
        ))
    }
    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<bool> {
        let values = PyDict::new(py);
        for (key, value) in &self.values {
            values.set_item(key, python(py, value, true)?)?;
        }
        values.eq(other)
    }
    fn cached_fields(&self) -> Vec<String> {
        self.cache.keys().cloned().collect()
    }
}

pub fn decode(py: Python<'_>, data: &[u8]) -> PyResult<Py<PyList>> {
    if data.is_empty() {
        return Ok(PyList::empty(py).unbind());
    }
    if !data.ends_with(b"\n") {
        return Err(PyValueError::new_err("incomplete record"));
    }
    let result = PyList::empty(py);
    for line in data[..data.len() - 1].split(|b| *b == b'\n') {
        let mut decoder = serde_json::Deserializer::from_slice(line);
        let parsed = Strict.deserialize(&mut decoder).and_then(|record| {
            decoder.end()?;
            Ok(record)
        });
        let mut record = match parsed {
            Ok(record) => record,
            Err(_) => {
                result.append(crate::json::record(py, line)?)?;
                continue;
            }
        };
        let object = record
            .as_object_mut()
            .ok_or_else(|| PyValueError::new_err("record must be object"))?;
        let kind = object
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if let Some(payload) = object.get("data") {
            if record_validation::valid(&kind, payload) {
                // Only validated envelopes retain a lazy payload. Preserve all
                // original keys, including an explicit null source.
                let complete = object.len() == if object.contains_key("source") { 5 } else { 4 }
                    && object.get("source").is_none_or(|source| {
                        source.is_null() || source.as_str().is_some_and(|s| !s.is_empty())
                    })
                    && object
                        .get("seq")
                        .and_then(Value::as_i64)
                        .is_some_and(|s| s >= 0)
                    && object.get("time").and_then(Value::as_i64).is_some();
                if !complete {
                    // Invalid envelopes need the canonical constructor's error;
                    // do not replace their ordinary JSON payload.
                    result.append(python(py, &record, false)?)?;
                    continue;
                }
                let Value::Object(payload) = object.get_mut("data").unwrap().take() else {
                    unreachable!()
                };
                let payload = Py::new(
                    py,
                    Payload {
                        kind: kind.clone(),
                        values: payload,
                        cache: HashMap::new(),
                    },
                )?;
                let decoded = PyDict::new(py);
                for (key, value) in &*object {
                    if key == "data" {
                        decoded.set_item(key, &payload)?;
                    } else {
                        decoded.set_item(key, python(py, value, false)?)?;
                    }
                }
                result.append(decoded)?;
                continue;
            }
        }
        result.append(python(py, &record, false)?)?;
    }
    Ok(result.unbind())
}
