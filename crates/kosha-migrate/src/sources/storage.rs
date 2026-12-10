//! Unified object/file reader supporting local paths, local globs, `s3://`,
//! and `gs://` prefixes via `object_store`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path as ObjPath;
use object_store::ObjectStore;
use url::Url;

use crate::connector::MigrateError;

#[derive(Debug, Clone)]
pub struct ResolvedObject {
    /// Display / checkpoint URI (local path or `s3://...` / `gs://...`).
    pub uri: String,
    /// Path key inside the backing `ObjectStore` (only for remote stores).
    pub object_key: Option<ObjPath>,
    /// Local filesystem path (only for local files).
    pub local_path: Option<PathBuf>,
    pub size_bytes: u64,
}

/// Abstracts listing and reading files from either the local filesystem (with
/// directory/glob expansion) or cloud object storage (`s3://`, `gs://`).
pub struct StorageSource {
    uri: String,
    remote: Option<(Arc<dyn ObjectStore>, String, String)>, // (store, scheme, bucket)
    runtime: Option<tokio::runtime::Runtime>,
}

impl StorageSource {
    pub fn open(uri: &str) -> Result<Self, MigrateError> {
        if uri.starts_with("s3://") || uri.starts_with("gs://") {
            let parsed = Url::parse(uri)
                .map_err(|e| MigrateError::Config(format!("invalid URI {uri:?}: {e}")))?;
            let scheme = parsed.scheme().to_string();
            let bucket = parsed
                .host_str()
                .ok_or_else(|| MigrateError::Config(format!("URI {uri:?} missing bucket name")))?
                .to_string();

            let store: Arc<dyn ObjectStore> = match scheme.as_str() {
                "s3" => {
                    let mut builder =
                        object_store::aws::AmazonS3Builder::from_env().with_bucket_name(&bucket);
                    if let Ok(ep) = std::env::var("AWS_ENDPOINT_URL") {
                        if !ep.is_empty() {
                            builder = builder.with_endpoint(ep).with_allow_http(true);
                        }
                    }
                    Arc::new(builder.build().map_err(|e| {
                        MigrateError::Config(format!("configure S3 store for {uri:?}: {e}"))
                    })?)
                }
                "gs" => {
                    let builder = object_store::gcp::GoogleCloudStorageBuilder::from_env()
                        .with_bucket_name(&bucket);
                    Arc::new(builder.build().map_err(|e| {
                        MigrateError::Config(format!("configure GCS store for {uri:?}: {e}"))
                    })?)
                }
                _ => unreachable!(),
            };

            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|e| MigrateError::Io(format!("create tokio runtime: {e}")))?;

            Ok(Self {
                uri: uri.to_string(),
                remote: Some((store, scheme, bucket)),
                runtime: Some(runtime),
            })
        } else {
            Ok(Self {
                uri: uri.to_string(),
                remote: None,
                runtime: None,
            })
        }
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    /// Resolve all matching files for this source, filtered by allowed
    /// extensions (lowercase, without leading dot) when traversing directories
    /// or object-store prefixes.
    pub fn list_objects(&self, extensions: &[&str]) -> Result<Vec<ResolvedObject>, MigrateError> {
        if let Some((store, scheme, bucket)) = &self.remote {
            let parsed = Url::parse(&self.uri)
                .map_err(|e| MigrateError::Config(format!("invalid URI {:?}: {e}", self.uri)))?;
            let raw_prefix = parsed.path().trim_start_matches('/');
            let prefix = if raw_prefix.is_empty() {
                None
            } else {
                Some(ObjPath::from(raw_prefix))
            };
            let rt = self.runtime.as_ref().unwrap();
            let store = Arc::clone(store);
            let metas = rt.block_on(async move {
                use futures_util_list::collect_list;
                collect_list(store.as_ref(), prefix.as_ref()).await
            })?;

            let mut out = Vec::new();
            for meta in metas {
                let loc = meta.location.to_string();
                let matches_exact = raw_prefix == loc;
                if matches_exact || has_extension(&loc, extensions) {
                    out.push(ResolvedObject {
                        uri: format!("{scheme}://{bucket}/{loc}"),
                        object_key: Some(meta.location),
                        local_path: None,
                        size_bytes: meta.size as u64,
                    });
                }
            }
            out.sort_by(|a, b| a.uri.cmp(&b.uri));
            if out.is_empty() {
                return Err(MigrateError::Source(format!(
                    "no matching objects found at {:?}",
                    self.uri
                )));
            }
            return Ok(out);
        }

        // Local path, directory, or glob pattern.
        let path = Path::new(&self.uri);
        let mut paths: Vec<PathBuf> = Vec::new();
        if path.is_file() {
            paths.push(path.to_path_buf());
        } else if path.is_dir() {
            collect_dir_files(path, extensions, &mut paths)?;
        } else if contains_glob(&self.uri) {
            for entry in glob::glob(&self.uri)
                .map_err(|e| MigrateError::Config(format!("invalid glob {:?}: {e}", self.uri)))?
            {
                let p = entry.map_err(|e| MigrateError::Io(e.to_string()))?;
                if p.is_file() {
                    paths.push(p);
                }
            }
        } else {
            return Err(MigrateError::Source(format!(
                "source path {:?} does not exist",
                self.uri
            )));
        }

        paths.sort();
        if paths.is_empty() {
            return Err(MigrateError::Source(format!(
                "no matching files found at {:?}",
                self.uri
            )));
        }

        let mut out = Vec::with_capacity(paths.len());
        for p in paths {
            let size = std::fs::metadata(&p)?.len();
            out.push(ResolvedObject {
                uri: p.display().to_string(),
                object_key: None,
                local_path: Some(p),
                size_bytes: size,
            });
        }
        Ok(out)
    }

    /// Read the full bytes of a resolved object (local or remote).
    pub fn read_bytes(&self, obj: &ResolvedObject) -> Result<Bytes, MigrateError> {
        if let Some(local) = &obj.local_path {
            let data = std::fs::read(local)
                .map_err(|e| MigrateError::Io(format!("read {}: {e}", local.display())))?;
            return Ok(Bytes::from(data));
        }
        let (store, _, _) = self
            .remote
            .as_ref()
            .ok_or_else(|| MigrateError::Io("missing remote store".into()))?;
        let key = obj
            .object_key
            .as_ref()
            .ok_or_else(|| MigrateError::Io("missing object key".into()))?;
        let rt = self.runtime.as_ref().unwrap();
        let store = Arc::clone(store);
        let key = key.clone();
        rt.block_on(async move {
            let get = store
                .get(&key)
                .await
                .map_err(|e| MigrateError::Io(format!("get {key}: {e}")))?;
            get.bytes()
                .await
                .map_err(|e| MigrateError::Io(format!("read bytes {key}: {e}")))
        })
    }
}

fn contains_glob(s: &str) -> bool {
    s.contains('*') || s.contains('?') || s.contains('[')
}

fn has_extension(name: &str, exts: &[&str]) -> bool {
    if exts.is_empty() {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    exts.iter().any(|ext| lower.ends_with(&format!(".{ext}")))
}

fn collect_dir_files(
    dir: &Path,
    extensions: &[&str],
    out: &mut Vec<PathBuf>,
) -> Result<(), MigrateError> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        if p.is_dir() {
            collect_dir_files(&p, extensions, out)?;
        } else if p.is_file() {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if has_extension(name, extensions) {
                out.push(p);
            }
        }
    }
    Ok(())
}

mod futures_util_list {
    use object_store::path::Path as ObjPath;
    use object_store::{ObjectMeta, ObjectStore};

    use crate::connector::MigrateError;

    pub async fn collect_list(
        store: &dyn ObjectStore,
        prefix: Option<&ObjPath>,
    ) -> Result<Vec<ObjectMeta>, MigrateError> {
        let res = store
            .list_with_delimiter(prefix)
            .await
            .map_err(|e| MigrateError::Source(format!("list object store: {e}")))?;
        let mut all = res.objects;
        // Walk one level of common prefixes if caller gave a bucket/folder prefix.
        let mut queue = res.common_prefixes;
        while let Some(sub) = queue.pop() {
            let sub_res = store
                .list_with_delimiter(Some(&sub))
                .await
                .map_err(|e| MigrateError::Source(format!("list prefix {sub}: {e}")))?;
            all.extend(sub_res.objects);
            queue.extend(sub_res.common_prefixes);
        }
        Ok(all)
    }
}
