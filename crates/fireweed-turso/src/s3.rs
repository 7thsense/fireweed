//! [`LogStore`] on S3: put-if-absent is `PutObject` with
//! `If-None-Match: *` (AWS since August 2024; MinIO supports it too). A
//! `412 Precondition Failed` means the key exists.

use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::primitives::{ByteStream, SdkBody};

use crate::ship::{Body, BodyReader, LogStore};

pub struct S3Config {
    pub bucket: String,
    pub region: String,
    /// A custom endpoint (MinIO); `None` for AWS.
    pub endpoint: Option<String>,
    /// Static credentials; `None` uses the default AWS credential chain.
    pub credentials: Option<(String, String)>,
    pub force_path_style: bool,
}

pub struct S3LogStore {
    rt: tokio::runtime::Runtime,
    client: aws_sdk_s3::Client,
    bucket: String,
}

type HttpResponse = aws_sdk_s3::config::http::HttpResponse;

fn status<E>(e: &SdkError<E, HttpResponse>) -> Option<u16> {
    e.raw_response().map(|r| r.status().as_u16())
}

impl S3LogStore {
    pub fn new(cfg: S3Config) -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("fireweed-local-s3")
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let client = rt.block_on(async {
            let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .region(aws_config::Region::new(cfg.region.clone()));
            if let Some((id, secret)) = &cfg.credentials {
                loader = loader.credentials_provider(aws_credential_types::Credentials::new(
                    id, secret, None, None, "static",
                ));
            }
            let shared = loader.load().await;
            let mut b =
                aws_sdk_s3::config::Builder::from(&shared).force_path_style(cfg.force_path_style);
            if let Some(ep) = &cfg.endpoint {
                b = b.endpoint_url(ep);
            }
            aws_sdk_s3::Client::from_conf(b.build())
        });
        Ok(Self {
            rt,
            client,
            bucket: cfg.bucket,
        })
    }

    /// Creates the bucket if it does not exist (tests and local setups).
    pub fn ensure_bucket(&self) -> Result<(), String> {
        let r = self
            .rt
            .block_on(self.client.create_bucket().bucket(&self.bucket).send());
        match r {
            Ok(_) => Ok(()),
            Err(e) => {
                let s = format!("{e:?}");
                if s.contains("BucketAlreadyOwnedByYou") || s.contains("BucketAlreadyExists") {
                    Ok(())
                } else {
                    Err(s)
                }
            }
        }
    }
}

/// A [`Body`] read as it is sent: one chunk at a time, from its files.
struct Stream {
    r: BodyReader,
    left: u64,
}

impl http_body::Body for Stream {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        use std::io::Read;
        let mut buf = vec![0; (self.left as usize).min(64 << 10)];
        if buf.is_empty() {
            return std::task::Poll::Ready(None);
        }
        // A read from the page cache; it does not wait on the network.
        std::task::Poll::Ready(Some(self.r.read(&mut buf).and_then(|n| {
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            buf.truncate(n);
            self.left -= n as u64;
            Ok(http_body::Frame::data(bytes::Bytes::from(buf)))
        })))
    }

    fn is_end_stream(&self) -> bool {
        self.left == 0
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.left)
    }
}

impl LogStore for S3LogStore {
    fn put_if_absent_body(&self, key: &str, body: &Body) -> Result<bool, String> {
        let b = body.clone();
        let len = body.len();
        let stream = ByteStream::new(SdkBody::retryable(move || {
            SdkBody::from_body_1_x(Stream {
                r: b.reader(),
                left: len,
            })
        }));
        let r = self.rt.block_on(
            self.client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .if_none_match("*")
                .content_length(len as i64)
                .body(stream)
                .send(),
        );
        match r {
            Ok(_) => Ok(true),
            Err(e) if status(&e) == Some(412) => Ok(false),
            Err(e) => Err(format!("put {key}: {e:?}")),
        }
    }

    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        let r = self.rt.block_on(
            self.client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .if_none_match("*")
                .body(ByteStream::from(body.to_vec()))
                .send(),
        );
        match r {
            Ok(_) => Ok(true),
            Err(e) if status(&e) == Some(412) => Ok(false),
            Err(e) => Err(format!("put {key}: {e:?}")),
        }
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let r = self.rt.block_on(
            self.client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send(),
        );
        match r {
            Ok(o) => {
                let b = self
                    .rt
                    .block_on(o.body.collect())
                    .map_err(|e| format!("get {key}: {e}"))?;
                Ok(Some(b.into_bytes().to_vec()))
            }
            Err(e) if status(&e) == Some(404) => Ok(None),
            Err(e) => Err(format!("get {key}: {e:?}")),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        let mut keys = vec![];
        let mut token = None;
        loop {
            let r = self
                .rt
                .block_on(
                    self.client
                        .list_objects_v2()
                        .bucket(&self.bucket)
                        .prefix(prefix)
                        .set_continuation_token(token.clone())
                        .send(),
                )
                .map_err(|e| format!("list {prefix}: {e:?}"))?;
            keys.extend(
                r.contents()
                    .iter()
                    .filter_map(|o| o.key().map(String::from)),
            );
            token = r.next_continuation_token().map(String::from);
            if token.is_none() {
                break;
            }
        }
        keys.sort();
        Ok(keys)
    }
}
