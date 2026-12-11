//! AWS S3 and S3-compatible [`ObjectStore`] implementation (`aws-sdk-s3`).
//!
//! Preserves all existing S3 behavior: separate GET timeouts ([`GetClient`]),
//! parallel streaming multipart uploads, server-side `CopyObject` /
//! `UploadPartCopy`, `ListObjectVersions` + `DeleteObjects`, `AttemptLog`
//! per-attempt `maybe_applied` tracking for conditional WAL puts, SSE headers,
//! and Prometheus request/operation/byte counters.

use std::fmt::{self, Debug, Formatter};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::{
    content_range_total, BoxFuture, GetBytesOutput, GetOptions, GetStreamOutput, IncompleteUpload,
    ListObjectEntry, ListPage, ObjectHead, ObjectStore, ObjectStoreError, PutCondition, PutOptions,
    PutResult, StoreBackendKind, StreamBody, VersionEntry, VersionListPage,
};
use crate::s3_storage::{
    log_s3_error, multipart_part_concurrency, put_bytes, put_local_file, s3_answer_transient,
    s3_transient, ApplySse, GetClient, GetTimeouts, ObjectSse, S3Config,
};

/// `CopyObject` handles objects up to 5 GiB; larger ones use `UploadPartCopy`.
const SINGLE_COPY_MAX: u64 = 5 * 1024 * 1024 * 1024;
const COPY_PART_BYTES: u64 = 1024 * 1024 * 1024;

/// AWS S3 / MinIO / S3-compatible [`ObjectStore`] backend.
pub(crate) struct S3ObjectStore {
    client: aws_sdk_s3::Client,
    get: GetClient,
    bucket: String,
    custom_endpoint: bool,
}

impl Debug for S3ObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3ObjectStore")
            .field("bucket", &self.bucket)
            .field("custom_endpoint", &self.custom_endpoint)
            .finish()
    }
}

impl S3ObjectStore {
    pub(crate) async fn new(
        config: &S3Config,
        timeouts: GetTimeouts,
        counts: &'static crate::s3_metrics::S3RequestCounts,
    ) -> Result<Self, String> {
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
        if let Some(ref region) = config.region {
            loader = loader.region(aws_config::Region::new(region.clone()));
        }
        if let (Some(key), Some(secret)) = (&config.access_key, &config.secret_key) {
            let creds = aws_sdk_s3::config::Credentials::new(key, secret, None, None, "kosha-env");
            loader = loader.credentials_provider(creds);
        }
        let shared = loader.load().await;

        let mut s3_builder = aws_sdk_s3::config::Builder::from(&shared);
        if let Some(ref endpoint) = config.endpoint {
            s3_builder = s3_builder.endpoint_url(endpoint);
        }
        if config.force_path_style {
            s3_builder = s3_builder.force_path_style(true);
        }
        s3_builder = s3_builder.interceptor(crate::s3_metrics::RequestCounter::new(
            counts,
            &config.bucket,
            &config.prefix,
        ));
        let client = aws_sdk_s3::Client::from_conf(s3_builder.build());
        Ok(Self::from_client(
            client,
            config.bucket.clone(),
            config.endpoint.is_some(),
            timeouts,
        ))
    }

    pub(crate) fn from_client(
        client: aws_sdk_s3::Client,
        bucket: String,
        custom_endpoint: bool,
        timeouts: GetTimeouts,
    ) -> Self {
        let get = GetClient::new(&client, timeouts);
        Self {
            client,
            get,
            bucket,
            custom_endpoint,
        }
    }

    #[cfg(test)]
    pub(crate) fn client(&self) -> &aws_sdk_s3::Client {
        &self.client
    }

    async fn multipart_copy(
        &self,
        dst_key: &str,
        source: &str,
        size: u64,
        sse: Option<&ObjectSse>,
    ) -> Result<(), ObjectStoreError> {
        use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
        let upload = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(dst_key)
            .apply_sse(sse)
            .send()
            .await
            .map_err(|e| {
                let short = log_s3_error("create_multipart_upload", dst_key, &e);
                classify_sdk_err(&e, format!("S3 create_multipart_upload {dst_key}: {short}"))
            })?;
        let upload_id = upload
            .upload_id()
            .ok_or_else(|| {
                ObjectStoreError::Permanent(format!(
                    "S3 create_multipart_upload {dst_key}: no upload id"
                ))
            })?
            .to_owned();
        let mut parts = Vec::new();
        let mut failure = None;
        for (index, (start, end)) in copy_part_ranges(size, COPY_PART_BYTES)
            .into_iter()
            .enumerate()
        {
            let number = index as i32 + 1;
            match self
                .client
                .upload_part_copy()
                .bucket(&self.bucket)
                .key(dst_key)
                .upload_id(&upload_id)
                .part_number(number)
                .copy_source(source)
                .copy_source_range(format!("bytes={start}-{end}"))
                .send()
                .await
            {
                Ok(out) => parts.push(
                    CompletedPart::builder()
                        .set_e_tag(
                            out.copy_part_result()
                                .and_then(|r| r.e_tag())
                                .map(Into::into),
                        )
                        .part_number(number)
                        .build(),
                ),
                Err(e) => {
                    let short = log_s3_error("upload_part_copy", dst_key, &e);
                    failure = Some(classify_sdk_err(
                        &e,
                        format!("S3 upload_part_copy {dst_key} part {number}: {short}"),
                    ));
                    break;
                }
            }
        }
        if failure.is_none() {
            match self
                .client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(dst_key)
                .upload_id(&upload_id)
                .multipart_upload(
                    CompletedMultipartUpload::builder()
                        .set_parts(Some(parts))
                        .build(),
                )
                .send()
                .await
            {
                Ok(_) => return Ok(()),
                Err(e) => {
                    let short = log_s3_error("complete_multipart_upload", dst_key, &e);
                    failure = Some(classify_sdk_err(
                        &e,
                        format!("S3 complete_multipart_upload {dst_key}: {short}"),
                    ));
                }
            }
        }
        let _ = self
            .client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(dst_key)
            .upload_id(&upload_id)
            .send()
            .await;
        Err(failure.unwrap_or_else(|| {
            ObjectStoreError::Permanent(format!("S3 multipart copy {dst_key} failed"))
        }))
    }
}

impl ObjectStore for S3ObjectStore {
    fn kind(&self) -> StoreBackendKind {
        StoreBackendKind::S3
    }

    fn bucket(&self) -> &str {
        &self.bucket
    }

    fn body_deadline(&self, bytes: u64) -> Option<Duration> {
        Some(self.get.timeouts.body(bytes))
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        data: Vec<u8>,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult, ObjectStoreError>> {
        Box::pin(async move {
            let conditional = !matches!(opts.condition, PutCondition::None);
            if !conditional && data.len() as u64 > 5 * 1024 * 1024 {
                put_bytes(
                    self.client.clone(),
                    self.bucket.clone(),
                    key.to_string(),
                    data,
                    opts.sse,
                )
                .await
                .map_err(kosha_to_store_err)?;
                return Ok(PutResult::default());
            }

            let mut request = self
                .client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .apply_sse(opts.sse.as_ref())
                .body(aws_sdk_s3::primitives::ByteStream::from(data));
            match &opts.condition {
                PutCondition::None => {}
                PutCondition::IfAbsent => {
                    request = request.if_none_match("*");
                }
                PutCondition::IfMatch(etag) => {
                    request = request.if_match(etag);
                }
                PutCondition::IfGenerationMatch(gen) => {
                    if *gen == 0 {
                        request = request.if_none_match("*");
                    } else {
                        request = request.if_match(gen.to_string());
                    }
                }
            }
            let attempts = AttemptLog::default();
            let resp = request
                .customize()
                .interceptor(attempts.clone())
                .send()
                .await;
            match resp {
                Ok(out) => Ok(PutResult {
                    etag: out.e_tag().map(str::to_string),
                    generation: out.version_id().and_then(|v| v.parse::<u64>().ok()),
                }),
                Err(error) => {
                    let status = error.raw_response().map(|r| r.status().as_u16());
                    if conditional && matches!(status, Some(412 | 409)) {
                        return Err(ObjectStoreError::PreconditionFailed(format!(
                            "S3 put_object (status {status:?}): {error}"
                        )));
                    }
                    let short = log_s3_error("put_object", key, &error);
                    let message = format!("S3 put_object (status {status:?}): {short}");
                    match s3_transient(&error) {
                        Some(maybe_applied) => Err(ObjectStoreError::Transient {
                            message,
                            maybe_applied: maybe_applied || attempts.any_maybe_applied(),
                        }),
                        None => Err(ObjectStoreError::Permanent(message)),
                    }
                }
            }
        })
    }

    fn put_file<'a>(
        &'a self,
        key: &'a str,
        path: PathBuf,
        sse: Option<ObjectSse>,
        part_slots: Arc<tokio::sync::Semaphore>,
    ) -> BoxFuture<'a, Result<(u64, u32), ObjectStoreError>> {
        Box::pin(async move {
            put_local_file(
                self.client.clone(),
                self.bucket.clone(),
                key.to_string(),
                path,
                sse,
                part_slots,
            )
            .await
            .map_err(kosha_to_store_err)
        })
    }

    fn get_bytes<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetBytesOutput, ObjectStoreError>> {
        Box::pin(async move {
            let mut req = self.get.client.get_object().bucket(&self.bucket).key(key);
            if let Some(range) = opts.range {
                req = req.range(range.http_header_value());
            }
            if let Some(ref etag) = opts.if_match {
                req = req.if_match(etag);
            }
            let resp = req.send().await.map_err(|e| classify_get_err(key, &e))?;
            let len = resp.content_length().unwrap_or(0).max(0) as u64;
            let total_size = resp
                .content_range()
                .and_then(content_range_total)
                .unwrap_or(len);
            let etag = resp.e_tag().map(str::to_string);
            let generation = resp.version_id().and_then(|v| v.parse::<u64>().ok());
            let bytes = self
                .get
                .collect(resp, key)
                .await
                .map_err(kosha_to_store_err)?
                .into_bytes()
                .to_vec();
            Ok(GetBytesOutput {
                bytes,
                total_size,
                etag,
                generation,
            })
        })
    }

    fn get_stream<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetStreamOutput, ObjectStoreError>> {
        Box::pin(async move {
            let mut req = self.get.client.get_object().bucket(&self.bucket).key(key);
            if let Some(range) = opts.range {
                req = req.range(range.http_header_value());
            }
            if let Some(ref etag) = opts.if_match {
                req = req.if_match(etag);
            }
            let resp = req.send().await.map_err(|e| classify_get_err(key, &e))?;
            let len = resp.content_length().unwrap_or(0).max(0) as u64;
            let total_size = resp
                .content_range()
                .and_then(content_range_total)
                .unwrap_or(len);
            let etag = resp.e_tag().map(str::to_string);
            let generation = resp.version_id().and_then(|v| v.parse::<u64>().ok());
            Ok(GetStreamOutput {
                body: StreamBody::S3(resp.body),
                len,
                total_size,
                etag,
                generation,
            })
        })
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectHead, ObjectStoreError>> {
        Box::pin(async move {
            let resp = self
                .client
                .head_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(|e| {
                    let status = e.raw_response().map(|r| r.status().as_u16());
                    if e.as_service_error().is_some_and(|se| se.is_not_found())
                        || status == Some(404)
                    {
                        return ObjectStoreError::NotFound(format!("S3 head_object: {e}"));
                    }
                    let short = log_s3_error("head_object", key, &e);
                    classify_sdk_err(&e, format!("S3 head_object: {short}"))
                })?;
            Ok(ObjectHead {
                size: resp.content_length().unwrap_or(0).max(0) as u64,
                etag: resp.e_tag().map(str::to_string),
                generation: resp.version_id().and_then(|v| v.parse::<u64>().ok()),
                last_modified_ms: resp
                    .last_modified()
                    .and_then(|t| t.to_millis().ok())
                    .map(|ms| ms.max(0) as u64),
            })
        })
    }

    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        delimiter: Option<&'a str>,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ListPage, ObjectStoreError>> {
        Box::pin(async move {
            let mut req = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix);
            if let Some(d) = delimiter {
                req = req.delimiter(d);
            }
            if let Some(t) = token {
                req = req.continuation_token(t);
            }
            let resp = req.send().await.map_err(|e| {
                let short = log_s3_error("list_objects_v2", prefix, &e);
                classify_sdk_err(&e, format!("S3 list_objects_v2: {short}"))
            })?;
            let objects = resp
                .contents()
                .iter()
                .filter_map(|obj| {
                    let key = obj.key()?.to_string();
                    Some(ListObjectEntry {
                        key,
                        size: obj.size().unwrap_or(0).max(0) as u64,
                        last_modified_ms: obj
                            .last_modified()
                            .and_then(|t| t.to_millis().ok())
                            .map(|ms| ms.max(0) as u64),
                        etag: obj.e_tag().map(str::to_string),
                        generation: None,
                    })
                })
                .collect();
            let common_prefixes = resp
                .common_prefixes()
                .iter()
                .filter_map(|cp| cp.prefix().map(str::to_string))
                .collect();
            let next_token = resp
                .next_continuation_token()
                .filter(|_| resp.is_truncated().unwrap_or(true))
                .map(str::to_string);
            Ok(ListPage {
                objects,
                common_prefixes,
                next_token,
            })
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            match self
                .client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
            {
                Ok(_) => Ok(()),
                Err(e) if e.raw_response().map(|r| r.status().as_u16()) == Some(404) => Ok(()),
                Err(e) => {
                    let short = log_s3_error("delete_object", key, &e);
                    Err(classify_sdk_err(
                        &e,
                        format!("S3 delete_object {key}: {short}"),
                    ))
                }
            }
        })
    }

    fn delete_batch<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            use aws_sdk_s3::types::{Delete, ObjectIdentifier};
            for batch in keys.chunks(1000) {
                if batch.is_empty() {
                    continue;
                }
                let objects = batch
                    .iter()
                    .map(|k| ObjectIdentifier::builder().key(k).build())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| ObjectStoreError::Permanent(format!("S3 delete batch: {e}")))?;
                let delete = Delete::builder()
                    .set_objects(Some(objects))
                    .quiet(true)
                    .build()
                    .map_err(|e| ObjectStoreError::Permanent(format!("S3 delete batch: {e}")))?;
                let out = self
                    .client
                    .delete_objects()
                    .bucket(&self.bucket)
                    .delete(delete)
                    .send()
                    .await
                    .map_err(|e| {
                        let short = log_s3_error("delete_objects", &self.bucket, &e);
                        classify_sdk_err(&e, format!("S3 delete_objects: {short}"))
                    })?;
                if let Some(first) = out.errors().first() {
                    return Err(classify_delete_objects_errors(
                        out.errors(),
                        format!(
                            "S3 delete_objects: {} of {} objects failed, first {}: {}",
                            out.errors().len(),
                            batch.len(),
                            first.key().unwrap_or("?"),
                            first.message().unwrap_or("unknown error")
                        ),
                    ));
                }
            }
            Ok(())
        })
    }

    fn copy<'a>(
        &'a self,
        src_key: &'a str,
        dst_key: &'a str,
        size_hint: u64,
        sse: Option<ObjectSse>,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            let source = encode_s3_copy_source(&self.bucket, src_key);
            if size_hint > SINGLE_COPY_MAX {
                return self
                    .multipart_copy(dst_key, &source, size_hint, sse.as_ref())
                    .await;
            }
            self.client
                .copy_object()
                .bucket(&self.bucket)
                .key(dst_key)
                .copy_source(&source)
                .apply_sse(sse.as_ref())
                .send()
                .await
                .map(|_| ())
                .map_err(|e| {
                    let status = e.raw_response().map(|r| r.status().as_u16());
                    if status == Some(404) {
                        return ObjectStoreError::NotFound(format!(
                            "S3 copy_object {source} -> {dst_key}: {e}"
                        ));
                    }
                    let short = log_s3_error("copy_object", dst_key, &e);
                    classify_sdk_err(&e, format!("S3 copy_object {source} -> {dst_key}: {short}"))
                })
        })
    }

    fn list_versions_page<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<VersionListPage, ObjectStoreError>> {
        Box::pin(async move {
            let (key_marker, version_marker) = decode_version_cursor(token);
            let page = self
                .client
                .list_object_versions()
                .bucket(&self.bucket)
                .prefix(prefix)
                .set_key_marker(key_marker)
                .set_version_id_marker(version_marker)
                .send()
                .await
                .map_err(|e| {
                    let short = log_s3_error("list_object_versions", prefix, &e);
                    classify_sdk_err(&e, format!("S3 list_object_versions: {short}"))
                })?;

            let mut entries = Vec::new();
            for (key, version) in page
                .versions()
                .iter()
                .map(|v| (v.key(), v.version_id()))
                .chain(
                    page.delete_markers()
                        .iter()
                        .map(|v| (v.key(), v.version_id())),
                )
            {
                let (Some(key), Some(version)) = (key, version) else {
                    return Err(ObjectStoreError::Permanent(
                        "S3 version listing returned an entry without a key or version ID".into(),
                    ));
                };
                if !key.starts_with(prefix) {
                    return Err(ObjectStoreError::Permanent(
                        "S3 version listing returned a key outside the deletion prefix".into(),
                    ));
                }
                entries.push(VersionEntry {
                    key: key.to_string(),
                    version_id: version.to_string(),
                });
            }

            let next_token = if page.is_truncated().unwrap_or_default() {
                let next =
                    encode_version_cursor(page.next_key_marker(), page.next_version_id_marker());
                if next.is_none() || next.as_deref() == token {
                    return Err(ObjectStoreError::Permanent(
                        "S3 version listing did not advance".into(),
                    ));
                }
                next
            } else {
                None
            };

            Ok(VersionListPage {
                entries,
                next_token,
            })
        })
    }

    fn delete_versions<'a>(
        &'a self,
        entries: &'a [VersionEntry],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            use aws_sdk_s3::types::{Delete, ObjectIdentifier};
            for batch in entries.chunks(1000) {
                if batch.is_empty() {
                    continue;
                }
                let objects = batch
                    .iter()
                    .map(|e| {
                        ObjectIdentifier::builder()
                            .key(&e.key)
                            .version_id(&e.version_id)
                            .build()
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| ObjectStoreError::Permanent(format!("S3 delete batch: {e}")))?;
                let delete = Delete::builder()
                    .set_objects(Some(objects))
                    .quiet(true)
                    .build()
                    .map_err(|e| ObjectStoreError::Permanent(format!("S3 delete batch: {e}")))?;
                let out = self
                    .client
                    .delete_objects()
                    .bucket(&self.bucket)
                    .delete(delete)
                    .send()
                    .await
                    .map_err(|e| {
                        let short = log_s3_error("delete_objects", &self.bucket, &e);
                        classify_sdk_err(&e, format!("S3 delete_objects: {short}"))
                    })?;
                if !out.errors().is_empty() {
                    return Err(classify_delete_objects_errors(
                        out.errors(),
                        format!(
                            "S3 delete_objects: {} of {} versions failed",
                            out.errors().len(),
                            batch.len()
                        ),
                    ));
                }
            }
            Ok(())
        })
    }

    fn list_incomplete_uploads<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, Result<Vec<IncompleteUpload>, ObjectStoreError>> {
        Box::pin(async move {
            // MinIO's prefixed listing treats the prefix as an exact object key.
            let list_prefix = (!self.custom_endpoint).then(|| prefix.to_owned());
            let mut markers: (Option<String>, Option<String>) = (None, None);
            let mut matches = Vec::new();
            loop {
                let page = self
                    .client
                    .list_multipart_uploads()
                    .bucket(&self.bucket)
                    .set_prefix(list_prefix.clone())
                    .set_key_marker(markers.0.clone())
                    .set_upload_id_marker(markers.1.clone())
                    .send()
                    .await
                    .map_err(|e| {
                        let short = log_s3_error("list_multipart_uploads", prefix, &e);
                        classify_sdk_err(&e, format!("S3 list_multipart_uploads: {short}"))
                    })?;
                for upload in page.uploads() {
                    let Some(key) = upload.key() else {
                        return Err(ObjectStoreError::Permanent(
                            "S3 multipart listing returned an upload without a key".into(),
                        ));
                    };
                    if !key.starts_with(prefix) {
                        continue;
                    }
                    let Some(id) = upload.upload_id() else {
                        return Err(ObjectStoreError::Permanent(
                            "S3 multipart listing returned an upload without an ID".into(),
                        ));
                    };
                    matches.push(IncompleteUpload {
                        key: key.to_string(),
                        upload_id: id.to_string(),
                    });
                }
                if !page.is_truncated().unwrap_or_default() {
                    return Ok(matches);
                }
                let next = (
                    page.next_key_marker().map(str::to_owned),
                    page.next_upload_id_marker().map(str::to_owned),
                );
                if next.0.is_none() || next == markers {
                    return Err(ObjectStoreError::Permanent(
                        "S3 multipart listing did not advance".into(),
                    ));
                }
                markers = next;
            }
        })
    }

    fn abort_incomplete_upload<'a>(
        &'a self,
        key: &'a str,
        upload_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            match self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(upload_id)
                .send()
                .await
            {
                Ok(_) => Ok(()),
                Err(e)
                    if e.as_service_error()
                        .is_some_and(|se| se.is_no_such_upload()) =>
                {
                    Ok(())
                }
                Err(e) => {
                    let short = log_s3_error("abort_multipart_upload", key, &e);
                    Err(classify_sdk_err(
                        &e,
                        format!("S3 abort_multipart_upload: {short}"),
                    ))
                }
            }
        })
    }

    fn presign_get<'a>(
        &'a self,
        key: &'a str,
        expires_in: Duration,
    ) -> BoxFuture<'a, Result<String, ObjectStoreError>> {
        Box::pin(async move {
            let config = aws_sdk_s3::presigning::PresigningConfig::expires_in(expires_in)
                .map_err(|e| ObjectStoreError::Permanent(format!("presigning config: {e}")))?;
            self.client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .presigned(config)
                .await
                .map(|req| req.uri().to_string())
                .map_err(|e| {
                    let short = log_s3_error("presign get_object", key, &e);
                    classify_sdk_err(&e, format!("S3 presign get_object: {short}"))
                })
        })
    }
}

/// Tracks whether any SDK retry attempt of a conditional put may have landed
/// on S3 before failing (timeout / connection drop / non-throttling 5xx).
#[derive(Debug, Clone, Default)]
struct AttemptLog(Arc<Mutex<Vec<bool>>>);

impl AttemptLog {
    fn any_maybe_applied(&self) -> bool {
        self.0.lock().unwrap().iter().any(|&maybe| maybe)
    }
}

impl aws_sdk_s3::config::Intercept for AttemptLog {
    fn name(&self) -> &'static str {
        "AttemptLog"
    }

    fn read_after_attempt(
        &self,
        context: &aws_sdk_s3::config::interceptors::FinalizerInterceptorContextRef<'_>,
        _runtime_components: &aws_sdk_s3::config::RuntimeComponents,
        _cfg: &mut aws_sdk_s3::config::ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        use aws_sdk_s3::error::ProvideErrorMetadata;
        use aws_sdk_s3::operation::put_object::PutObjectError;
        let Some(Err(error)) = context.output_or_error() else {
            return Ok(());
        };
        let maybe_applied = match context.response() {
            None => true,
            Some(response) => {
                let code = error
                    .as_operation_error()
                    .and_then(|e| e.downcast_ref::<PutObjectError>())
                    .and_then(|e| e.code());
                s3_answer_transient(Some(response.status().as_u16()), code).unwrap_or(false)
            }
        };
        self.0.lock().unwrap().push(maybe_applied);
        Ok(())
    }
}

fn classify_sdk_err<E>(
    e: &aws_sdk_s3::error::SdkError<E, aws_sdk_s3::config::http::HttpResponse>,
    message: String,
) -> ObjectStoreError
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    match s3_transient(e) {
        Some(maybe_applied) => ObjectStoreError::Transient {
            message,
            maybe_applied,
        },
        None => ObjectStoreError::Permanent(message),
    }
}

fn classify_get_err(
    key: &str,
    e: &aws_sdk_s3::error::SdkError<
        aws_sdk_s3::operation::get_object::GetObjectError,
        aws_sdk_s3::config::http::HttpResponse,
    >,
) -> ObjectStoreError {
    let status = e.raw_response().map(|r| r.status().as_u16());
    if e.as_service_error().is_some_and(|se| se.is_no_such_key()) || status == Some(404) {
        return ObjectStoreError::NotFound(format!("S3 get_object: {e}"));
    }
    if status == Some(412) {
        return ObjectStoreError::PreconditionFailed(format!("S3 get_object: {e}"));
    }
    if status == Some(416) {
        return ObjectStoreError::RangeNotSatisfiable(format!("S3 get_object: {e}"));
    }
    let short = log_s3_error("get_object", key, e);
    classify_sdk_err(e, format!("S3 get_object: {short}"))
}

fn classify_delete_objects_errors(
    errors: &[aws_sdk_s3::types::Error],
    message: String,
) -> ObjectStoreError {
    let all_transient = errors.iter().all(|e| {
        s3_answer_transient(None, e.code()).is_some()
            || matches!(e.code(), Some("InternalError" | "ServiceUnavailable"))
    });
    if all_transient {
        ObjectStoreError::Transient {
            message,
            maybe_applied: true,
        }
    } else {
        ObjectStoreError::Permanent(message)
    }
}

fn kosha_to_store_err(e: kosha_core::KoshaError) -> ObjectStoreError {
    match e {
        kosha_core::KoshaError::StorageUnavailable {
            message,
            maybe_applied,
        } => ObjectStoreError::Transient {
            message,
            maybe_applied,
        },
        other => ObjectStoreError::Permanent(other.to_string()),
    }
}

fn encode_s3_copy_source(bucket: &str, key: &str) -> String {
    let mut out = format!("{bucket}/");
    for byte in key.as_bytes() {
        match *byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(*byte as char)
            }
            b => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            }
        }
    }
    out
}

fn copy_part_ranges(size: u64, part_bytes: u64) -> Vec<(u64, u64)> {
    let mut ranges = Vec::new();
    let mut start = 0;
    while start < size {
        let end = (start + part_bytes).min(size) - 1;
        ranges.push((start, end));
        start = end + 1;
    }
    ranges
}

fn encode_version_cursor(key: Option<&str>, version: Option<&str>) -> Option<String> {
    let key = key?;
    Some(match version {
        Some(v) => format!("{key}\0{v}"),
        None => key.to_string(),
    })
}

fn decode_version_cursor(token: Option<&str>) -> (Option<String>, Option<String>) {
    let Some(token) = token else {
        return (None, None);
    };
    match token.split_once('\0') {
        Some((k, v)) => (Some(k.to_string()), Some(v.to_string())),
        None => (Some(token.to_string()), None),
    }
}

#[allow(dead_code)]
fn _keep_multipart_concurrency_linked() -> usize {
    multipart_part_concurrency()
}
