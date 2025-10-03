//! WAT record parsing and processing

use crate::domain::etld1;
use anyhow::Result;
use serde::Deserialize;
use std::collections::HashMap;

/// WAT record structure (simplified)
#[derive(Debug, Deserialize)]
pub struct WATRecord {
    #[serde(rename = "Envelope")]
    pub envelope: Envelope,
}

#[derive(Debug, Deserialize)]
pub struct Envelope {
    #[serde(rename = "WARC-Header-Metadata")]
    pub warc_header_metadata: WARCHeaderMetadata,
    #[serde(rename = "Payload-Metadata")]
    pub payload_metadata: PayloadMetadata,
}

#[derive(Debug, Deserialize)]
pub struct WARCHeaderMetadata {
    #[serde(rename = "WARC-Target-URI")]
    pub warc_target_uri: String,
}

#[derive(Debug, Deserialize)]
pub struct PayloadMetadata {
    #[serde(rename = "HTTP-Response-Metadata")]
    pub http_response_metadata: HTTPResponseMetadata,
}

#[derive(Debug, Deserialize)]
pub struct HTTPResponseMetadata {
    #[serde(rename = "HTML-Metadata")]
    pub html_metadata: HTMLMetadata,
}

#[derive(Debug, Deserialize)]
pub struct HTMLMetadata {
    #[serde(rename = "Links", default)]
    pub links: Vec<Link>,
}

#[derive(Debug, Deserialize)]
pub struct Link {
    pub url: String,
}

/// Result of parsing a WAT record
#[derive(Debug)]
pub struct WATParseResult {
    pub source_domain: String,
    pub target_domains: HashMap<String, i32>,
}

/// Process a WAT record from raw JSON bytes
pub fn process_wat_record(raw: &[u8]) -> Result<WATParseResult> {
    let record: WATRecord = serde_json::from_slice(raw)?;

    // Get source domain
    let src_url = &record.envelope.warc_header_metadata.warc_target_uri;
    let src_dom =
        etld1(src_url).ok_or_else(|| anyhow::anyhow!("invalid source URL: {}", src_url))?;

    let mut target_domains = HashMap::new();
    let links = &record
        .envelope
        .payload_metadata
        .http_response_metadata
        .html_metadata
        .links;

    for link in links {
        if let Some(tgt_dom) = etld1(&link.url) {
            // Skip same-domain links
            if tgt_dom == src_dom {
                continue;
            }
            *target_domains.entry(tgt_dom).or_insert(0) += 1;
        }
    }

    Ok(WATParseResult {
        source_domain: src_dom,
        target_domains,
    })
}
