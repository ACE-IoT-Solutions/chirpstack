//! Bounded application receipt for PostgreSQL intake, distinct from MQTT PUBACK.
use std::time::Duration;

use anyhow::{Context, Result};
use diesel::sql_types::{BigInt, Binary, Text, Uuid as SqlUuid};
use diesel::{QueryableByName, sql_query};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use rumqttc::v5::mqttbytes::{QoS, v5::Publish};
use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const MAX_ROWS: i64 = 4096;
pub const MAX_RECEPTION_BYTES: usize = 4096;
pub const RESERVED_BYTES: u64 = MAX_ROWS as u64 * (MAX_RECEPTION_BYTES as u64 + 512);
const CREATED_PROPERTY: &str = "ace-origin-created-ms";
const DEADLINE_PROPERTY: &str = "ace-origin-deadline-ms";

#[derive(Clone, Debug)]
pub struct Request {
    pub delivery_id: Uuid,
    pub gateway_id: String,
    pub event: String,
    pub payload_sha256: Vec<u8>,
    pub deadline_ms: i64,
    pub created_ms: i64,
    pub response_topic: String,
}

impl Request {
    pub fn parse(
        p: &Publish,
        prefix: &str,
        gateway: &str,
        event: &str,
        window: Duration,
    ) -> Result<Self> {
        anyhow::ensure!(
            p.qos == QoS::AtLeastOnce && !p.retain,
            "Admission request requires unretained QoS 1"
        );
        anyhow::ensure!(
            p.payload.len() <= 65536,
            "Admission wire payload exceeds bound"
        );
        anyhow::ensure!(matches!(event, "up" | "ack"), "Unsupported admission event");
        let id = lrwn::EUI64::from_str(gateway)?;
        anyhow::ensure!(id.to_string() == gateway, "Noncanonical gateway identity");
        anyhow::ensure!(
            prefix.len() <= 128
                && prefix.is_ascii()
                && !prefix
                    .chars()
                    .any(|c| c.is_control() || matches!(c, '+' | '#' | '$')),
            "Invalid receipt namespace"
        );
        let base = if prefix.is_empty() {
            format!("gateway/{gateway}")
        } else {
            format!("{prefix}/gateway/{gateway}")
        };
        anyhow::ensure!(
            p.topic.as_ref() == format!("{base}/event/{event}").as_bytes(),
            "Payload gateway does not match event namespace"
        );
        let properties = p
            .properties
            .as_ref()
            .context("Missing admission properties")?;
        let expiry = properties
            .message_expiry_interval
            .context("Missing message expiry")?;
        anyhow::ensure!(
            expiry > 0 && u64::from(expiry) <= window.as_secs(),
            "Message expiry exceeds recovery bound"
        );
        let response_topic = format!("{base}/command/admitted");
        anyhow::ensure!(
            properties.response_topic.as_deref() == Some(response_topic.as_str()),
            "Receipt destination is not the gateway's fixed admission topic"
        );
        let delivery_id = Uuid::from_slice(
            properties
                .correlation_data
                .as_ref()
                .context("Missing delivery ID")?,
        )?;
        anyhow::ensure!(!delivery_id.is_nil(), "Nil delivery ID");
        let timestamp = |key: &str| -> Result<i64> {
            let values = properties
                .user_properties
                .iter()
                .filter(|(k, _)| k == key)
                .collect::<Vec<_>>();
            anyhow::ensure!(
                values.len() == 1,
                "Exactly one origin timestamp property required"
            );
            let raw = &values[0].1;
            let value = raw.parse::<i64>().context("Invalid origin timestamp")?;
            anyhow::ensure!(
                value > 0 && value.to_string() == *raw,
                "Noncanonical origin timestamp"
            );
            Ok(value)
        };
        let deadline_ms = timestamp(DEADLINE_PROPERTY)?;
        let created_ms = timestamp(CREATED_PROPERTY)?;
        Ok(Self {
            delivery_id,
            gateway_id: gateway.into(),
            event: event.into(),
            payload_sha256: Sha256::digest(&p.payload).to_vec(),
            deadline_ms,
            created_ms,
            response_topic,
        })
    }
    pub fn validate_new_at(&self, now_ms: i64, window: Duration) -> Result<()> {
        anyhow::ensure!(
            self.created_ms <= now_ms
                && self.deadline_ms > now_ms
                && self.deadline_ms.saturating_sub(self.created_ms) <= window.as_millis() as i64,
            "Origin is expired or outside recovery window"
        );
        Ok(())
    }
    pub fn receipt(&self, intake_id: Uuid) -> Result<Receipt> {
        let receipt = Receipt {
            version: 1,
            status: "admitted",
            gateway_id: self.gateway_id.clone(),
            event: self.event.clone(),
            delivery_id: self.delivery_id.to_string(),
            payload_sha256: hex::encode(&self.payload_sha256),
            intake_id: intake_id.to_string(),
            origin_deadline_ms: self.deadline_ms,
            origin_created_ms: self.created_ms,
        };
        anyhow::ensure!(
            serde_json::to_vec(&receipt)?.len() <= 512,
            "Receipt envelope exceeds bound"
        );
        Ok(receipt)
    }
}
use std::str::FromStr;

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Receipt {
    version: u8,
    status: &'static str,
    gateway_id: String,
    event: String,
    delivery_id: String,
    payload_sha256: String,
    pub intake_id: String,
    origin_deadline_ms: i64,
    origin_created_ms: i64,
}

#[derive(QueryableByName)]
struct Ledger {
    #[diesel(sql_type=Binary)]
    gateway_id: Vec<u8>,
    #[diesel(sql_type=Text)]
    region: String,
    #[diesel(sql_type=Text)]
    event: String,
    #[diesel(sql_type=Binary)]
    payload_sha256: Vec<u8>,
    #[diesel(sql_type=BigInt)]
    origin_deadline_ms: i64,
    #[diesel(sql_type=BigInt)]
    origin_created_ms: i64,
    #[diesel(sql_type=SqlUuid)]
    intake_id: Uuid,
}
#[derive(QueryableByName)]
struct Number {
    #[diesel(sql_type=BigInt)]
    value: i64,
}
#[derive(QueryableByName)]
struct Setting {
    #[diesel(sql_type=Text)]
    value: String,
}

pub async fn prune(conn: &mut AsyncPgConnection) -> Result<()> {
    sql_query("DELETE FROM durable_uplink_receipt WHERE retain_until<clock_timestamp()")
        .execute(conn)
        .await?;
    Ok(())
}

/// Caller holds the shared admission advisory lock. Lookup precedes expiry and
/// quota checks: a retry confirms prior custody, never renews its deadline/TTL.
pub async fn existing(
    conn: &mut AsyncPgConnection,
    region: &str,
    request: &Request,
) -> Result<Option<Uuid>> {
    let rows=sql_query("SELECT gateway_id,region,event,payload_sha256,origin_deadline_ms,origin_created_ms,intake_id FROM durable_uplink_receipt WHERE delivery_id=$1")
        .bind::<SqlUuid,_>(request.delivery_id).load::<Ledger>(conn).await?;
    if let Some(row) = rows.as_slice().first() {
        anyhow::ensure!(
            row.gateway_id == lrwn::EUI64::from_str(&request.gateway_id)?.to_vec()
                && row.region == region
                && row.event == request.event
                && row.payload_sha256 == request.payload_sha256
                && row.origin_deadline_ms == request.deadline_ms
                && row.origin_created_ms == request.created_ms,
            "Delivery identity reused with different content or scope"
        );
        return Ok(Some(row.intake_id));
    }
    Ok(None)
}

pub async fn validate_new(
    conn: &mut AsyncPgConnection,
    request: &Request,
    window: Duration,
) -> Result<()> {
    let now = sql_query("SELECT (extract(epoch FROM clock_timestamp())*1000)::bigint AS value")
        .get_result::<Number>(conn)
        .await?
        .value;
    request.validate_new_at(now, window)?;
    let count = sql_query("SELECT count(*) AS value FROM durable_uplink_receipt")
        .get_result::<Number>(conn)
        .await?
        .value;
    anyhow::ensure!(count < MAX_ROWS, "Admission receipt ledger is full");
    ensure_commit_policy(conn).await
}
pub async fn ensure_commit_policy(conn: &mut AsyncPgConnection) -> Result<()> {
    let setting = sql_query("SELECT current_setting('synchronous_commit') AS value")
        .get_result::<Setting>(conn)
        .await?;
    anyhow::ensure!(
        matches!(setting.value.as_str(), "on" | "remote_apply"),
        "Receipt requires synchronous PostgreSQL commit policy"
    );
    // This observes the session policy, not replica custody. Deployment still
    // requires independently qualified synchronous replication and fencing.
    Ok(())
}
pub async fn insert(
    conn: &mut AsyncPgConnection,
    region: &str,
    request: &Request,
    intake_id: Uuid,
    reception: &[u8],
    window: Duration,
) -> Result<()> {
    anyhow::ensure!(
        reception.len() <= MAX_RECEPTION_BYTES,
        "Receipt reception facts exceed bound"
    );
    let count =
        sql_query("SELECT count(*) AS value FROM durable_uplink_receipt WHERE intake_id=$1")
            .bind::<SqlUuid, _>(intake_id)
            .get_result::<Number>(conn)
            .await?
            .value;
    anyhow::ensure!(count < 32, "Intake receipt census exceeds bound");
    sql_query("INSERT INTO durable_uplink_receipt(delivery_id,gateway_id,region,event,payload_sha256,origin_deadline_ms,intake_id,reception,retain_until,origin_created_ms) VALUES($1,$2,$3,$4,$5,$6,$7,$8,clock_timestamp()+$9*interval '1 second',$10)")
        .bind::<SqlUuid,_>(request.delivery_id).bind::<Binary,_>(lrwn::EUI64::from_str(&request.gateway_id)?.to_vec()).bind::<Text,_>(region).bind::<Text,_>(&request.event).bind::<Binary,_>(&request.payload_sha256).bind::<BigInt,_>(request.deadline_ms).bind::<SqlUuid,_>(intake_id).bind::<Binary,_>(reception).bind::<BigInt,_>((window.as_secs()*2) as i64).bind::<BigInt,_>(request.created_ms).execute(conn).await?;
    Ok(())
}

#[cfg(test)]
#[path = "admission_receipt_tests.rs"]
pub(crate) mod tests;
