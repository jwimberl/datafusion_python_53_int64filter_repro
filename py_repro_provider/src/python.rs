use datafusion_ffi::table_provider::FFI_TableProvider;
use datafusion_python_util::ffi_logical_codec_from_pycapsule;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use repro_provider::ReproProvider;
use std::ffi::CString;
use std::path::Path;
use std::sync::Arc;

#[pyclass(
    from_py_object,
    name = "ReproProvider",
    module = "py_repro_provider",
    subclass
)]
#[derive(Clone)]
pub(crate) struct PyReproProvider {
    inner: Arc<ReproProvider>,
}

#[pymethods]
impl PyReproProvider {
    #[new]
    fn new(base_path: &str) -> Self {
        let base_path = Path::new(base_path);
        let provider = ReproProvider::try_new(base_path).unwrap();
        PyReproProvider {
            inner: Arc::new(provider),
        }
    }

    fn __datafusion_table_provider__<'py>(
        &self,
        py: Python<'py>,
        session: Bound<PyAny>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let name = CString::new("datafusion_table_provider").unwrap();
        let codec = ffi_logical_codec_from_pycapsule(session)?;
        let ffi_provider =
            FFI_TableProvider::new_with_ffi_codec(self.inner.clone(), true, None, codec);
        PyCapsule::new(py, ffi_provider, Some(name))
    }
}

#[pymodule]
fn py_repro_provider(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyReproProvider>()?;
    Ok(())
}
