mod event;
mod json;
mod record_validation;
mod records;
mod stream;
use pyo3::exceptions::{PyRecursionError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use std::collections::HashSet;

fn freeze(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    ancestors: &mut HashSet<usize>,
    depth: usize,
) -> PyResult<Py<PyAny>> {
    if depth > 500 {
        return Err(PyRecursionError::new_err("event data is too deeply nested"));
    }
    // Exact built-in checks avoid allocating a Python type reference per value.
    if value.is_instance_of::<records::Payload>()
        || value.is_none()
        || value.is_exact_instance_of::<PyBool>()
        || value.is_exact_instance_of::<PyString>()
    {
        return Ok(value.clone().unbind());
    }
    if value.is_exact_instance_of::<PyInt>() {
        let n = value.extract::<i64>().map_err(|_| {
            PyValueError::new_err("JSON integers must be within the exact JavaScript range")
        })?;
        if !(-9007199254740991..=9007199254740991).contains(&n) {
            return Err(PyValueError::new_err(
                "JSON integers must be within the exact JavaScript range",
            ));
        }
        return Ok(value.clone().unbind());
    }
    if value.is_exact_instance_of::<PyFloat>() {
        let n = value.extract::<f64>()?;
        if !n.is_finite() || (n == 0.0 && n.is_sign_negative()) {
            return Err(PyValueError::new_err(
                "JSON numbers must be finite and not negative zero",
            ));
        }
        return Ok(value.clone().unbind());
    }
    let identity = value.as_ptr() as usize;
    if !ancestors.insert(identity) {
        return Err(PyValueError::new_err("event data must not contain cycles"));
    }
    let result = if value.is_exact_instance_of::<PyList>() {
        let values = value
            .cast::<PyList>()?
            .iter()
            .map(|v| freeze(py, &v, ancestors, depth + 1))
            .collect::<PyResult<Vec<_>>>()?;
        PyTuple::new(py, values)?.into_any().unbind()
    } else if value.is_exact_instance_of::<PyDict>() {
        let dict = PyDict::new(py);
        for (key, entry) in value.cast::<PyDict>()?.iter() {
            if !key.is_exact_instance_of::<PyString>() {
                return Err(PyTypeError::new_err("JSON object keys must be strings"));
            }
            dict.set_item(key, freeze(py, &entry, ancestors, depth + 1)?)?;
        }
        // CPython owns a strong reference to the fresh dict; it is never exposed mutable.
        unsafe { Py::from_owned_ptr_or_err(py, pyo3::ffi::PyDictProxy_New(dict.as_ptr()))? }
    } else {
        return Err(PyTypeError::new_err(
            "event data must contain only plain JSON values",
        ));
    };
    ancestors.remove(&identity);
    Ok(result)
}

#[pymodule]
fn codec(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<json::Record>()?;
    m.add_class::<stream::Stream>()?;
    m.add_class::<records::Payload>()?;
    m.py()
        .import("collections.abc")?
        .getattr("Mapping")?
        .call_method1("register", (m.getattr("Payload")?,))?;
    Ok(())
}
