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
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, ClientConfigKey, GetOptions, MultipartUpload, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, WriteMultipart,
};
use tokio::runtime::Runtime;

/// Object metadata key holding a file's SHA-256 (letters only: Azure metadata names are
/// identifiers).
pub const SHA_KEY: &str = "wdgsha256";
/// Files larger than this are uploaded in parts of this size.
pub const DEFAULT_PART_SIZE: usize = 16 << 20;
/// Parts of one file in flight at once (at most; see DEFAULT_MAX_REQUESTS).
const PART_CONCURRENCY: usize = 4;
/// Upload requests in flight at once across every worker thread of a run, by default. Each
/// generator thread uploads its own files, so without a shared limit a 14-thread run had up to
/// 56 parts of 16 MiB in flight: on a slow uplink every one of them outlived the request timeout.
pub const DEFAULT_MAX_REQUESTS: usize = 8;
/// Time limit of one request, by default (object_store's own default is 30 s, which a 16 MiB part
/// needs more than below ~4.5 Mbit/s of upload per request in flight).
pub const DEFAULT_TIMEOUT_SECS: u64 = 600;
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
    slots: Slots,
}

/// A counting semaphore over request slots, shared by every thread that uploads through a sink.
pub struct Slots {
    max: usize,
    used: Mutex<usize>,
    freed: Condvar,
}

/// Slots held for one upload; released on drop.
pub struct SlotGuard<'a> {
    slots: &'a Slots,
    n: usize,
}

impl Slots {
    pub fn new(max: usize) -> Slots {
        Slots {
            max: max.max(1),
            used: Mutex::new(0),
            freed: Condvar::new(),
        }
    }

    /// Blocks until `n` slots (at most all of them) are free, then holds them.
    pub fn acquire(&self, n: usize) -> SlotGuard<'_> {
        let n = n.clamp(1, self.max);
        let mut used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        while *used + n > self.max {
            used = self.freed.wait(used).unwrap_or_else(|e| e.into_inner());
        }
        *used += n;
        SlotGuard { slots: self, n }
    }
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        let mut used = self.slots.used.lock().unwrap_or_else(|e| e.into_inner());
        *used -= self.n;
        self.slots.freed.notify_all();
    }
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
    redact_values(&redact_xml(&redact_urls(msg)))
}

/// Error-body elements that echo the request's credentials or signature back (S3's
/// SignatureDoesNotMatch carries the canonical request, whose signed headers include the session
/// token; InvalidAccessKeyId and others carry the access key id; Azure's 403 carries the string to
/// sign). Their content is replaced.
const ECHOED: &[&str] = &[
    "AWSAccessKeyId",
    "CanonicalRequest",
    "CanonicalRequestBytes",
    "StringToSign",
    "StringToSignBytes",
    "SignatureProvided",
    "AuthenticationErrorDetail",
];

/// Credential variables whose values must never appear in a message, whatever echoes them.
const SECRET_VARS: &[&str] = &[
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AZURE_STORAGE_ACCOUNT_KEY",
    "AZURE_STORAGE_ACCESS_KEY",
    "AZURE_STORAGE_SAS_TOKEN",
    "AZURE_STORAGE_SAS_KEY",
    "AZURE_CLIENT_SECRET",
    "GOOGLE_SERVICE_ACCOUNT_KEY",
];

fn redact_urls(msg: &str) -> String {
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

fn redact_xml(msg: &str) -> String {
    let mut out = msg.to_string();
    for tag in ECHOED {
        let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
        let mut from = 0;
        while let Some(i) = out[from..].find(&open) {
            let body = from + i + open.len();
            // up to the closing tag, or to the end of a message cut short inside the element
            let end = out[body..].find(&close).map_or(out.len(), |j| body + j);
            out.replace_range(body..end, "[redacted]");
            from = body + "[redacted]".len();
        }
    }
    out
}

fn redact_values(msg: &str) -> String {
    let mut out = msg.to_string();
    for var in SECRET_VARS {
        if let Ok(v) = std::env::var(var) {
            let v = v.trim();
            if v.len() >= 8 {
                out = out.replace(v, "[redacted]");
            }
        }
    }
    out
}

fn err<E: std::fmt::Display>(what: &str) -> impl Fn(E) -> String + '_ {
    move |e| redact(&format!("{what}: {e}"))
}

impl ObjectSink {
    /// Opens an object-store URL (s3://bucket/prefix, gs://bucket/prefix, az://container/prefix or
    /// abfs[s]://...), with credentials from the environment.
    /// `max_requests`: upload requests in flight across all threads (default DEFAULT_MAX_REQUESTS);
    /// `timeout_secs`: time limit of one request (default DEFAULT_TIMEOUT_SECS).
    pub fn open(
        url: &str,
        part_size: Option<usize>,
        max_requests: Option<usize>,
        timeout_secs: Option<u64>,
    ) -> Result<ObjectSink, String> {
        let location = public_location(url)?;
        let u = url::Url::parse(url).map_err(|e| format!("not a URL: {e}"))?;
        let max_requests = max_requests.unwrap_or(DEFAULT_MAX_REQUESTS);
        if max_requests < 1 {
            return Err("max_requests must be at least 1".into());
        }
        let timeout = format!("{}s", timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS).max(1));
        // set per key, so the client options the environment gives (AWS_ALLOW_HTTP, ...) stay
        let store: Arc<dyn ObjectStore> = match u.scheme() {
            "s3" | "s3a" => Arc::new(
                object_store::aws::AmazonS3Builder::from_env()
                    .with_url(url)
                    .with_config(
                        object_store::aws::AmazonS3ConfigKey::Client(ClientConfigKey::Timeout),
                        &timeout,
                    )
                    .build()
                    .map_err(err(&location))?,
            ),
            "gs" => Arc::new(
                object_store::gcp::GoogleCloudStorageBuilder::from_env()
                    .with_url(url)
                    .with_config(
                        object_store::gcp::GoogleConfigKey::Client(ClientConfigKey::Timeout),
                        &timeout,
                    )
                    .build()
                    .map_err(err(&location))?,
            ),
            "az" | "abfs" | "abfss" | "azure" => Arc::new(
                object_store::azure::MicrosoftAzureBuilder::from_env()
                    .with_url(url)
                    .with_config(
                        object_store::azure::AzureConfigKey::Client(ClientConfigKey::Timeout),
                        &timeout,
                    )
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
            slots: Slots::new(max_requests),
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
        let size = std::fs::metadata(local)
            .map_err(|e| format!("{}: {e}", local.display()))?
            .len();
        // one request for a single PUT; a multipart upload holds the parts it may have in flight
        let want = if size <= self.part_size as u64 {
            1
        } else {
            PART_CONCURRENCY
        };
        let _slots = self.slots.acquire(want);
        let parts = want.min(self.slots.max);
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
            match self
                .rt
                .block_on(self.upload(local, &path, attrs.clone(), parts))
            {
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
        parts: usize,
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
        write_parts(up, &mut f, self.part_size, parts).await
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

/// Writes `f` through a multipart upload in parts of `part_size`, at most `parts` in flight, and
/// completes it (WriteMultipart::finish aborts the upload if a part or the completion fails).
pub async fn write_parts(
    up: Box<dyn MultipartUpload>,
    f: &mut impl Read,
    part_size: usize,
    parts: usize,
) -> Result<(), String> {
    let mut w = WriteMultipart::new_with_chunk_size(up, part_size);
    let mut buf = vec![0u8; part_size];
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
            w.wait_for_capacity(parts.max(1))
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

#[cfg(test)]
mod tests {
    use super::Slots;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn slots_cap_requests_in_flight_across_threads() {
        // 14 uploader threads, 4 parts each wanted, 8 slots: never more than 8 held at once
        let slots = Arc::new(Slots::new(8));
        let held = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let hs: Vec<_> = (0..14)
            .map(|i| {
                let (slots, held, peak) = (slots.clone(), held.clone(), peak.clone());
                std::thread::spawn(move || {
                    for _ in 0..20 {
                        let want = if i % 3 == 0 { 1 } else { 4 };
                        let _g = slots.acquire(want);
                        let now = held.fetch_add(want, Ordering::SeqCst) + want;
                        peak.fetch_max(now, Ordering::SeqCst);
                        std::thread::sleep(std::time::Duration::from_micros(200));
                        held.fetch_sub(want, Ordering::SeqCst);
                    }
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) <= 8);
        assert!(peak.load(Ordering::SeqCst) >= 4);
    }

    #[test]
    fn a_request_wider_than_the_limit_still_runs() {
        let slots = Slots::new(2);
        let _g = slots.acquire(4); // clamped to the 2 slots there are, instead of waiting forever
    }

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
    fn signature_errors_do_not_echo_credentials() {
        // the body S3 returns for a wrong secret: the canonical request carries the token header
        let body = "Server returned non-2xx status code: 403 Forbidden: <?xml version=\"1.0\"?>\
            <Error><Code>SignatureDoesNotMatch</Code><Message>The request signature we calculated \
            does not match</Message><AWSAccessKeyId>ASIAEXAMPLEKEY12345</AWSAccessKeyId>\
            <StringToSign>AWS4-HMAC-SHA256 abc</StringToSign><SignatureProvided>deadbeef\
            </SignatureProvided><StringToSignBytes>41 57</StringToSignBytes><CanonicalRequest>GET\n/\n\
            x-amz-security-token:IQoJb3JpZ2luX2VjEXAMPLETOKEN</CanonicalRequest>\
            <CanonicalRequestBytes>47 45</CanonicalRequestBytes><RequestId>R1</RequestId></Error>";
        let r = redact(body);
        for leak in [
            "ASIAEXAMPLEKEY12345",
            "IQoJb3JpZ2lu",
            "deadbeef",
            "AWS4-HMAC-SHA256 abc",
            "47 45",
        ] {
            assert!(!r.contains(leak), "{leak} left in {r}");
        }
        assert!(r.contains("<Code>SignatureDoesNotMatch</Code>"));
        assert!(r.contains("<RequestId>R1</RequestId>"));
        // a message cut inside an element loses the rest of it
        assert_eq!(
            redact("x <CanonicalRequest>GET / x-amz-security-token:TOK"),
            "x <CanonicalRequest>[redacted]"
        );
    }

    #[test]
    fn credential_values_from_the_environment_are_scrubbed() {
        // a variable no other test reads, so setting it does not race them
        std::env::set_var("AZURE_STORAGE_SAS_KEY", "sv=2024&sig=wdgSecretSasValue");
        let r = redact("failed with key sv=2024&sig=wdgSecretSasValue in the body");
        std::env::remove_var("AZURE_STORAGE_SAS_KEY");
        assert_eq!(r, "failed with key [redacted] in the body");
    }

    #[test]
    fn unknown_schemes_are_refused() {
        assert!(ObjectSink::open("ftp://x/y", None, None, None).is_err());
        assert!(ObjectSink::open("s3://b/p", Some(1 << 20), None, None).is_err());
        assert!(ObjectSink::open("s3://b/p", None, Some(0), None).is_err());
    }
}
