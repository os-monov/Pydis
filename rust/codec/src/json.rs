//! Complete JSON decoding for values outside the compact history representation.
//! Parsing lives in Rust; CPython is used only to construct the resulting values.
use pyo3::exceptions::{PyRecursionError, PyTypeError, PyUnicodeDecodeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyInt, PyList};

/// Stateless JSON object serialization with optional newline-delimited batches.
#[pyclass(module = "pydis.codec")]
pub struct Record;

#[pymethods]
impl Record {
    #[staticmethod]
    #[pyo3(signature = (data, *, many=false))]
    fn decode(py: Python<'_>, data: &[u8], many: bool) -> PyResult<Py<PyAny>> {
        if many {
            Ok(crate::records::decode(py, data)?.into_any())
        } else {
            record(py, data)
        }
    }

    #[staticmethod]
    fn encode(py: Python<'_>, data: &Bound<'_, PyDict>) -> PyResult<Py<PyAny>> {
        // Keep the established Python encoder's numeric, Unicode and error behavior.
        let options = PyDict::new(py);
        options.set_item("ensure_ascii", false)?;
        options.set_item("allow_nan", false)?;
        options.set_item("separators", (",", ":"))?;
        options.set_item("default", wrap_pyfunction!(encode_mapping, py)?)?;
        py.import("json")?
            .getattr("dumps")?
            .call((data,), Some(&options))?
            .call_method1("encode", ("utf-8",))
            .map(Bound::unbind)
    }
}

// JSON's default hook only materializes our immutable mapping representations.
#[pyfunction]
fn encode_mapping(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
    if value.is_instance_of::<crate::records::Payload>()
        || value.is_instance(&py.import("types")?.getattr("MappingProxyType")?)?
    {
        return py
            .import("builtins")?
            .getattr("dict")?
            .call1((value,))
            .map(Bound::unbind);
    }
    Err(PyTypeError::new_err("value is not JSON serializable"))
}

struct Parser<'a, 'py> {
    py: Python<'py>,
    text: &'a str,
    offset: usize,
}

impl<'a, 'py> Parser<'a, 'py> {
    fn error(&self, message: &str) -> PyErr {
        // Retain the public exception class without calling a Python JSON parser.
        let mut end = self.offset.min(self.text.len());
        while !self.text.is_char_boundary(end) {
            end -= 1;
        }
        match self
            .py
            .import("json")
            .and_then(|m| m.getattr("JSONDecodeError"))
            .and_then(|class| class.call1((message, self.text, self.text[..end].chars().count())))
        {
            Ok(error) => PyErr::from_value(error),
            Err(error) => error,
        }
    }
    fn whitespace(&mut self) {
        while self
            .text
            .as_bytes()
            .get(self.offset)
            .is_some_and(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        {
            self.offset += 1;
        }
    }
    fn take(&mut self, byte: u8) -> bool {
        if self.text.as_bytes().get(self.offset) == Some(&byte) {
            self.offset += 1;
            true
        } else {
            false
        }
    }
    fn hex(&mut self) -> PyResult<u32> {
        let end = self.offset + 4;
        let bytes = self
            .text
            .as_bytes()
            .get(self.offset..end)
            .ok_or_else(|| self.error("Invalid unicode escape"))?;
        if !bytes.iter().all(u8::is_ascii_hexdigit) {
            return Err(self.error("Invalid unicode escape"));
        }
        let value = u32::from_str_radix(&self.text[self.offset..end], 16).unwrap();
        self.offset = end;
        Ok(value)
    }
    fn string(&mut self) -> PyResult<Py<PyAny>> {
        self.offset += 1; // Opening quote.
        let mut points: Vec<u32> = Vec::new();
        loop {
            let ch = self.text[self.offset..]
                .chars()
                .next()
                .ok_or_else(|| self.error("Unterminated string"))?;
            self.offset += ch.len_utf8();
            match ch {
                '"' => break,
                '\\' => {
                    let escaped = self
                        .text
                        .as_bytes()
                        .get(self.offset)
                        .copied()
                        .ok_or_else(|| self.error("Unterminated escape"))?;
                    self.offset += 1;
                    let value = match escaped {
                        b'"' => 34,
                        b'\\' => 92,
                        b'/' => 47,
                        b'b' => 8,
                        b'f' => 12,
                        b'n' => 10,
                        b'r' => 13,
                        b't' => 9,
                        b'u' => {
                            let first = self.hex()?;
                            if (0xd800..=0xdbff).contains(&first)
                                && self.text[self.offset..].starts_with("\\u")
                            {
                                let saved = self.offset;
                                self.offset += 2;
                                let second = self.hex()?;
                                if (0xdc00..=0xdfff).contains(&second) {
                                    0x10000 + ((first - 0xd800) << 10) + (second - 0xdc00)
                                } else {
                                    self.offset = saved;
                                    first
                                }
                            } else {
                                first
                            }
                        }
                        _ => return Err(self.error("Invalid escape")),
                    };
                    points.push(value);
                }
                ch if ch < '\u{20}' => return Err(self.error("Invalid control character")),
                ch => points.push(ch as u32),
            }
        }
        // UTF-32 construction preserves lone surrogate code points accepted by
        // the Python API without requiring an invalid Rust UTF-8 string.
        let bytes: Vec<u8> = points.into_iter().flat_map(u32::to_le_bytes).collect();
        let mut byteorder = -1;
        unsafe {
            Py::from_owned_ptr_or_err(
                self.py,
                pyo3::ffi::PyUnicode_DecodeUTF32(
                    bytes.as_ptr().cast(),
                    bytes.len() as isize,
                    pyo3::ffi::c_str!("surrogatepass").as_ptr(),
                    &mut byteorder,
                ),
            )
        }
    }
    fn number(&mut self) -> PyResult<Py<PyAny>> {
        let start = self.offset;
        self.take(b'-');
        if !self.take(b'0') {
            let digits = self.offset;
            while self
                .text
                .as_bytes()
                .get(self.offset)
                .is_some_and(u8::is_ascii_digit)
            {
                self.offset += 1;
            }
            if digits == self.offset {
                return Err(self.error("Expecting value"));
            }
        }
        let mut float = false;
        if self.take(b'.') {
            float = true;
            let digits = self.offset;
            while self
                .text
                .as_bytes()
                .get(self.offset)
                .is_some_and(u8::is_ascii_digit)
            {
                self.offset += 1;
            }
            if digits == self.offset {
                return Err(self.error("Expecting fractional digits"));
            }
        }
        if self.take(b'e') || self.take(b'E') {
            float = true;
            if !self.take(b'+') {
                self.take(b'-');
            }
            let digits = self.offset;
            while self
                .text
                .as_bytes()
                .get(self.offset)
                .is_some_and(u8::is_ascii_digit)
            {
                self.offset += 1;
            }
            if digits == self.offset {
                return Err(self.error("Expecting exponent digits"));
            }
        }
        let raw = &self.text[start..self.offset];
        if float {
            let value = raw
                .parse::<f64>()
                .map_err(|_| self.error("Invalid number"))?;
            Ok(value.into_pyobject(self.py)?.into_any().unbind())
        } else {
            // CPython's arbitrary-precision integer constructor also preserves
            // its configured digit limit; this is conversion, not JSON parsing.
            Ok(self
                .py
                .get_type::<PyInt>()
                .call1((raw,))?
                .into_any()
                .unbind())
        }
    }
    fn value(&mut self, depth: usize) -> PyResult<Py<PyAny>> {
        if depth > 500 {
            return Err(PyRecursionError::new_err("JSON value is too deeply nested"));
        }
        self.whitespace();
        match self.text.as_bytes().get(self.offset).copied() {
            Some(b'"') => self.string(),
            Some(b'{') => {
                self.offset += 1;
                let result = PyDict::new(self.py);
                self.whitespace();
                if self.take(b'}') {
                    return Ok(result.into_any().unbind());
                }
                loop {
                    self.whitespace();
                    if self.text.as_bytes().get(self.offset) != Some(&b'"') {
                        return Err(self.error("Expecting property name"));
                    }
                    let key = self.string()?;
                    self.whitespace();
                    if !self.take(b':') {
                        return Err(self.error("Expecting colon"));
                    }
                    if result.contains(key.bind(self.py))? {
                        return Err(PyValueError::new_err("duplicate JSON key"));
                    }
                    result.set_item(key, self.value(depth + 1)?)?;
                    self.whitespace();
                    if self.take(b'}') {
                        break;
                    }
                    if !self.take(b',') {
                        return Err(self.error("Expecting comma"));
                    }
                }
                Ok(result.into_any().unbind())
            }
            Some(b'[') => {
                self.offset += 1;
                let result = PyList::empty(self.py);
                self.whitespace();
                if self.take(b']') {
                    return Ok(result.into_any().unbind());
                }
                loop {
                    result.append(self.value(depth + 1)?)?;
                    self.whitespace();
                    if self.take(b']') {
                        break;
                    }
                    if !self.take(b',') {
                        return Err(self.error("Expecting comma"));
                    }
                }
                Ok(result.into_any().unbind())
            }
            _ => {
                for (literal, value) in [
                    ("null", self.py.None()),
                    (
                        "true",
                        true.into_pyobject(self.py)?.to_owned().into_any().unbind(),
                    ),
                    (
                        "false",
                        false.into_pyobject(self.py)?.to_owned().into_any().unbind(),
                    ),
                    ("NaN", f64::NAN.into_pyobject(self.py)?.into_any().unbind()),
                    (
                        "Infinity",
                        f64::INFINITY.into_pyobject(self.py)?.into_any().unbind(),
                    ),
                    (
                        "-Infinity",
                        f64::NEG_INFINITY
                            .into_pyobject(self.py)?
                            .into_any()
                            .unbind(),
                    ),
                ] {
                    if self.text[self.offset..].starts_with(literal) {
                        self.offset += literal.len();
                        return Ok(value);
                    }
                }
                self.number()
            }
        }
    }
}

pub fn record(py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
    let text = match std::str::from_utf8(data) {
        Ok(text) => text,
        Err(error) => {
            return Err(PyErr::from_value(
                PyUnicodeDecodeError::new_utf8(py, data, error)?.into_any(),
            ))
        }
    };
    let mut parser = Parser {
        py,
        text,
        offset: 0,
    };
    let value = parser.value(0)?;
    parser.whitespace();
    if parser.offset != text.len() {
        return Err(parser.error("Extra data"));
    }
    if !value.bind(py).is_exact_instance_of::<PyDict>() {
        return Err(PyValueError::new_err("JSONL records must be objects"));
    }
    Ok(value)
}
