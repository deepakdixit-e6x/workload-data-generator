//! Object-store output (docs/design/sinks.md): chunk files go to s3://, gs:// or az:// (abfs[s]://)
//! URLs through the object_store crate. Each file is first written whole to a local staging folder
//! (as for local output), then uploaded under its final name (one PUT, or a multipart upload for
//! large files: the object appears only once complete), then removed from staging.
//!
//! Credentials come only from the environment and the standard provider chains of each cloud
//! (object_store's `from_env` builders); they are never logged and never part of an error message.
//! Error messages have the query part of any URL removed (where signed URLs carry signatures).

use std::fs::File;
use std::io::Read;
use std::path::Path as LocalPath;
use std::sync::Arc;
use std::time::Duration;

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, GetOptions, ObjectStore, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayload, WriteMultipart,
};
use tokio::runtime::Runtime;

/// Object metadata key holding a file's SHA-256 (letters only: Azure metadata names are
/// identifiers).
pub const SHA_KEY: &str = "wdgsha256";
/// Files larger than this are uploaded in parts of this size.
pub const DEFAULT_PART_SIZE: usize = 16 << 20;
/// Parts of one file in flight at once.
const PART_CONCURRENCY: usize = 4;
/// Whole-file attempts (each request inside is also retried by object_store with backoff).
const ATTEMPTS: u32 = 3;

/// Schemes taken as object-store URLs.
pub const SCHEMES: &[&str] = &["s3", "s3a", "gs", "az", "abfs", "abfss", "azure"];

/// An object-store folder: a bucket (container) and a prefix in it.
pub struct ObjectSink {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    rt: Runtime,
    part_size: usize,
    location: String,
}

/// The URL without user info, query or fragment: what may be recorded (manifests, messages).
pub fn public_location(url: &str) -> Result<String, String> {
    let mut u = url::Url::parse(url).map_err(|e| format!("not a URL: {e}"))?;
    let _ = u.set_username("");
    let _ = u.set_password(None);
    u.set_query(None);
    u.set_fragment(None);
    Ok(u.as_str().trim_end_matches('/').to_string())
}

/// Removes the query part of every http(s) URL in an error message.
pub fn redact(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some(i) = rest.find("http") {
        let (head, tail) = rest.split_at(i);
        out.push_str(head);
        if !(tail.starts_with("http://") || tail.starts_with("https://")) {
            out.push_str("http");
            rest = &tail[4..];
            continue;
        }
        let end = tail
            .find(|c: char| c.is_whitespace() || matches!(c, ')' | '"' | ',' | '>' | '\''))
            .unwrap_or(tail.len());
        let url = &tail[..end];
        out.push_str(url.split('?').next().unwrap_or(url));
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

fn err<E: std::fmt::Display>(what: &str) -> impl Fn(E) -> String + '_ {
    move |e| redact(&format!("{what}: {e}"))
}

impl ObjectSink {
    /// Opens an object-store URL (s3://bucket/prefix, gs://bucket/prefix, az://container/prefix or
    /// abfs[s]://...), with credentials from the environment.
    pub fn open(url: &str, part_size: Option<usize>) -> Result<ObjectSink, String> {
        let location = public_location(url)?;
        let u = url::Url::parse(url).map_err(|e| format!("not a URL: {e}"))?;
        let store: Arc<dyn ObjectStore> = match u.scheme() {
            "s3" | "s3a" => Arc::new(
                object_store::aws::AmazonS3Builder::from_env()
                    .with_url(url)
                    .build()
                    .map_err(err(&location))?,
            ),
            "gs" => Arc::new(
                object_store::gcp::GoogleCloudStorageBuilder::from_env()
                    .with_url(url)
                    .build()
                    .map_err(err(&location))?,
            ),
            "az" | "abfs" | "abfss" | "azure" => Arc::new(
                object_store::azure::MicrosoftAzureBuilder::from_env()
                    .with_url(url)
                    .build()
                    .map_err(err(&location))?,
            ),
            s => {
                return Err(format!(
                    "unsupported URL scheme {s:?}: s3, gs, az or abfs[s]"
                ))
            }
        };
        // abfs://container@account.dfs.core.windows.net/path: the path is the prefix as well
        let prefix = Path::from_url_path(u.path()).map_err(err(&location))?;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .map_err(|e| format!("tokio runtime: {e}"))?;
        let part_size = part_size.unwrap_or(DEFAULT_PART_SIZE);
        if part_size < 5 << 20 {
            return Err("part size must be at least 5 MiB".into());
        }
        Ok(ObjectSink {
            store,
            prefix,
            rt,
            part_size,
            location,
        })
    }

    /// The URL of the folder, without credentials, query or fragment.
    pub fn location(&self) -> &str {
        &self.location
    }

    fn path(&self, rel: &str) -> Result<Path, String> {
        let mut parts: Vec<String> = self
            .prefix
            .parts()
            .map(|p| p.as_ref().to_string())
            .collect();
        for p in rel.split('/') {
            if p.is_empty() || p == "." || p == ".." {
                return Err(format!("bad object name {rel:?}"));
            }
            parts.push(p.to_string());
        }
        Path::parse(parts.join("/")).map_err(|e| format!("bad object name {rel:?}: {e}"))
    }

    /// Uploads a local file as object `rel`, recording its SHA-256 in the object's metadata; one
    /// PUT up to the part size, a multipart upload above. Retried as a whole up to 3 times.
    pub fn put_file(&self, local: &LocalPath, rel: &str, sha256: &str) -> Result<(), String> {
        let path = self.path(rel)?;
        let mut attrs = Attributes::new();
        attrs.insert(
            Attribute::Metadata(SHA_KEY.into()),
            sha256.to_string().into(),
        );
        let mut last = String::new();
        for attempt in 0..ATTEMPTS {
            if attempt > 0 {
                std::thread::sleep(Duration::from_secs(1 << (2 * attempt))); // 4 s, 16 s
            }
            match self.rt.block_on(self.upload(local, &path, attrs.clone())) {
                Ok(()) => return Ok(()),
                Err(e) => last = e,
            }
        }
        Err(format!("{}/{rel}: {last}", self.location))
    }

    async fn upload(
        &self,
        local: &LocalPath,
        path: &Path,
        attrs: Attributes,
    ) -> Result<(), String> {
        let mut f = File::open(local).map_err(|e| format!("{}: {e}", local.display()))?;
        let size = f.metadata().map_err(|e| e.to_string())?.len();
        if size <= self.part_size as u64 {
            let mut buf = Vec::with_capacity(size as usize);
            f.read_to_end(&mut buf).map_err(|e| e.to_string())?;
            let opts = PutOptions {
                attributes: attrs,
                ..Default::default()
            };
            self.store
                .put_opts(path, PutPayload::from(buf), opts)
                .await
                .map_err(|e| redact(&e.to_string()))?;
            return Ok(());
        }
        let opts = PutMultipartOptions {
            attributes: attrs,
            ..Default::default()
        };
        let up = self
            .store
            .put_multipart_opts(path, opts)
            .await
            .map_err(|e| redact(&e.to_string()))?;
        let mut w = WriteMultipart::new_with_chunk_size(up, self.part_size);
        let mut buf = vec![0u8; self.part_size];
        let res: Result<(), String> = async {
            loop {
                let mut n = 0;
                while n < buf.len() {
                    let k = f.read(&mut buf[n..]).map_err(|e| e.to_string())?;
                    if k == 0 {
                        break;
                    }
                    n += k;
                }
                if n == 0 {
                    return Ok(());
                }
                w.wait_for_capacity(PART_CONCURRENCY)
                    .await
                    .map_err(|e| redact(&e.to_string()))?;
                w.write(&buf[..n]);
                if n < buf.len() {
                    return Ok(());
                }
            }
        }
        .await;
        match res {
            Ok(()) => {
                w.finish().await.map_err(|e| redact(&e.to_string()))?;
                Ok(())
            }
            Err(e) => {
                let _ = w.abort().await; // the upload error is the one reported
                Err(e)
            }
        }
    }

    /// Writes a small object (manifest, journal record) in one PUT.
    pub fn put_bytes(&self, rel: &str, data: Vec<u8>) -> Result<(), String> {
        let path = self.path(rel)?;
        self.rt
            .block_on(self.store.put(&path, PutPayload::from(data)))
            .map(|_| ())
            .map_err(err(&format!("{}/{rel}", self.location)))
    }

    /// The object's bytes, or None if there is no such object.
    pub fn get(&self, rel: &str) -> Result<Option<Vec<u8>>, String> {
        let path = self.path(rel)?;
        self.rt.block_on(async {
            match self.store.get(&path).await {
                Ok(r) => Ok(Some(
                    r.bytes()
                        .await
                        .map_err(err(&format!("{}/{rel}", self.location)))?
                        .to_vec(),
                )),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(redact(&format!("{}/{rel}: {e}", self.location))),
            }
        })
    }

    /// (size, SHA-256 from the object's metadata) of an object, or None if there is none.
    pub fn head(&self, rel: &str) -> Result<Option<(u64, Option<String>)>, String> {
        let path = self.path(rel)?;
        let opts = GetOptions {
            head: true,
            ..Default::default()
        };
        self.rt.block_on(async {
            match self.store.get_opts(&path, opts).await {
                Ok(r) => Ok(Some((
                    r.meta.size,
                    r.attributes
                        .get(&Attribute::Metadata(SHA_KEY.into()))
                        .map(|v| v.to_string()),
                ))),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(redact(&format!("{}/{rel}: {e}", self.location))),
            }
        })
    }

    /// Names (relative to the folder) of the objects under `rel_prefix`, sorted.
    pub fn list(&self, rel_prefix: &str) -> Result<Vec<String>, String> {
        let path = self.path(rel_prefix)?;
        let base = self.prefix.parts().count();
        let mut names: Vec<String> = self.rt.block_on(async {
            self.store
                .list(Some(&path))
                .map_ok(|m| {
                    m.location
                        .parts()
                        .skip(base)
                        .map(|p| p.as_ref().to_string())
                        .collect::<Vec<_>>()
                        .join("/")
                })
                .try_collect()
                .await
                .map_err(err(&format!("{}/{rel_prefix}", self.location)))
        })?;
        names.sort();
        Ok(names)
    }

    /// Deletes an object (no error if there is none).
    pub fn delete(&self, rel: &str) -> Result<(), String> {
        let path = self.path(rel)?;
        self.rt.block_on(async {
            match self.store.delete(&path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(redact(&format!("{}/{rel}: {e}", self.location))),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations_drop_credentials_and_queries() {
        assert_eq!(
            public_location("s3://key:secret@bucket/a/b/?sig=x#f").unwrap(),
            "s3://bucket/a/b"
        );
        assert_eq!(
            redact("PUT https://h/c/o?sv=1&sig=SECRET failed (http://x/y?a=b)"),
            "PUT https://h/c/o failed (http://x/y)"
        );
        assert_eq!(redact("no url, httpish text"), "no url, httpish text");
    }

    #[test]
    fn unknown_schemes_are_refused() {
        assert!(ObjectSink::open("ftp://x/y", None).is_err());
        assert!(ObjectSink::open("s3://b/p", Some(1 << 20)).is_err());
    }
}
