//! Deterministic faults scoped to one store and exact object keys.
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, path::Path,
};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Put,
    Multipart,
    Get,
    Delete,
    List,
    ListWithDelimiter,
    Copy,
}

#[derive(Debug)]
struct Fault {
    operation: Operation,
    path: Path,
    remaining: usize,
    error: Error,
}

#[derive(Debug, Clone)]
pub struct FailingObjectStore {
    inner: Arc<dyn ObjectStore>,
    faults: Arc<Mutex<Vec<Fault>>>,
}

impl FailingObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            faults: Default::default(),
        }
    }

    /// Calls are one-based per operation and key, counted from registration.
    pub fn fail_on(&self, operation: Operation, path: &Path, call: usize, error: Error) {
        assert!(call > 0);
        self.faults.lock().unwrap().push(Fault {
            operation,
            path: path.clone(),
            remaining: call,
            error,
        });
    }

    fn check(&self, operation: Operation, path: &Path) -> Result<()> {
        let mut faults = self.faults.lock().unwrap();
        for fault in faults
            .iter_mut()
            .filter(|f| f.operation == operation && f.path == *path)
        {
            fault.remaining -= 1;
        }
        if let Some(i) = faults.iter().position(|f| f.remaining == 0) {
            let error = faults.remove(i).error;
            faults.retain(|f| f.remaining != 0);
            return Err(error);
        }
        Ok(())
    }
}

impl std::fmt::Display for FailingObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailingObjectStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for FailingObjectStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.check(Operation::Put, path)?;
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.check(Operation::Multipart, path)?;
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        self.check(Operation::Get, path)?;
        self.inner.get_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = self.clone();
        self.inner.delete_stream(
            paths
                .and_then(move |path| {
                    futures::future::ready(store.check(Operation::Delete, &path).map(|_| path))
                })
                .boxed(),
        )
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        match self.check(Operation::List, prefix.unwrap_or(&Path::default())) {
            Ok(()) => self.inner.list(prefix),
            Err(error) => futures::stream::once(async { Err(error) }).boxed(),
        }
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.check(
            Operation::ListWithDelimiter,
            prefix.unwrap_or(&Path::default()),
        )?;
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.check(Operation::Copy, to)?;
        self.inner.copy_opts(from, to, opts).await
    }
}
