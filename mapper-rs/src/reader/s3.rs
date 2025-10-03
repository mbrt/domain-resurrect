//! S3 reader with blocking adapter

use super::PathReader;
use anyhow::Result;
use aws_config::BehaviorVersion;
use aws_sdk_s3::Client;
use std::io::Read;
use tokio::runtime::Runtime;
use url::Url;

/// Reader for S3 resources
pub struct S3PathReader {
    runtime: Runtime,
    client: Client,
    bucket: String,
    prefix: String,
}

impl S3PathReader {
    pub fn new(uri: &str) -> Result<Box<dyn PathReader>> {
        let parsed = Url::parse(uri)?;

        if parsed.scheme() != "s3" {
            anyhow::bail!("invalid scheme {:?}", parsed.scheme());
        }

        let bucket = parsed
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("missing bucket in S3 URI"))?
            .to_string();

        let prefix = parsed.path().trim_start_matches('/').to_string();

        // Create a minimal Tokio runtime for AWS SDK
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        // Load AWS config and create S3 client
        let client = runtime.block_on(async {
            let config = aws_config::defaults(BehaviorVersion::latest()).load().await;
            Client::new(&config)
        });

        Ok(Box::new(Self {
            runtime,
            client,
            bucket,
            prefix,
        }))
    }
}

impl PathReader for S3PathReader {
    fn open_path(&self, path: &str) -> Result<Box<dyn Read + Send>> {
        let key = if self.prefix.is_empty() {
            path.to_string()
        } else {
            format!("{}/{}", self.prefix, path)
        };

        // Use runtime.block_on() to make async call blocking
        let body = self.runtime.block_on(async {
            let result = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(&key)
                .send()
                .await?;

            Ok::<_, anyhow::Error>(result.body)
        })?;

        // Convert async stream to blocking reader
        let sync_reader = tokio_util::io::SyncIoBridge::new(body.into_async_read());
        Ok(Box::new(sync_reader))
    }
}
