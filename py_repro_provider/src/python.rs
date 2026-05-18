use datafusion_ffi::proto::logical_extension_codec::FFI_LogicalExtensionCodec;
use datafusion_ffi::table_provider::FFI_TableProvider;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use repro_provider::ReproProvider;
use std::ffi::CString;
use std::path::Path;
use std::sync::Arc;

pub(crate) fn ffi_logical_codec_from_pycapsule(
    obj: Bound<PyAny>,
) -> PyResult<FFI_LogicalExtensionCodec> {
    let attr_name = "__datafusion_logical_extension_codec__";
    let capsule = if obj.hasattr(attr_name)? {
        obj.getattr(attr_name)?.call0()?
    } else {
        obj
    };

    let capsule = capsule.cast::<PyCapsule>()?;

    let codec = unsafe { capsule.reference::<FFI_LogicalExtensionCodec>() };

    Ok(codec.clone())
}

#[pyclass(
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
