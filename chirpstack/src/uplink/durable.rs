//! PostgreSQL-backed intake and transactional outbox. Experimental and opt-in.
//! No admitted work is evicted to make space. RF and broker durability are separate contracts.
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result};
use diesel::sql_types::{BigInt, Binary, Integer, Jsonb, Text, Uuid as SqlUuid};
use diesel::{QueryableByName, sql_query};
use diesel_async::{AsyncConnection, RunQueryDsl};
use prost::Message;
use sha2::{Digest, Sha256};
use tracing::{error, warn};
use uuid::Uuid;

use super::admission_receipt;
use crate::{config, integration, storage};
use chirpstack_api::gw;
use lrwn::region::CommonName;
use storage::get_async_db_conn;

const MAX_BYTES: usize = 65536;
const MAX_RECEIVERS: usize = 32;
// Reserve the maximum logical payload for each admitted item, avoiding a hot
// shared byte-counter lock throughout device processing. Index/WAL/tuple bytes
// require separate filesystem capacity policy and are not included here.
const RESERVED_BYTES_PER_ITEM: u64 = MAX_BYTES as u64 * (1 + 16 * 2 + 16);
const LEASE_SECONDS: i64 = 30;
const ADMISSION_LOCK: i64 = 0x41434555504c494e;

tokio::task_local! {
    static WORK: Work;
}
struct Work {
    id: Uuid,
    failure: Mutex<Option<String>>,
}
pub fn in_work() -> bool {
    WORK.try_with(|_| ()).is_ok()
}

#[derive(Debug, thiserror::Error)]
#[error("Flow is outside qualified durable local Class A processing")]
pub struct UnsupportedFlow;

fn terminal_work_error(error: &anyhow::Error) -> bool {
    if error.downcast_ref::<UnsupportedFlow>().is_some() {
        return true;
    }
    matches!(
        error.downcast_ref::<super::error::Error>(),
        Some(super::error::Error::Abort | super::error::Error::RoamingIsNotAllowed)
    ) || matches!(
        error.downcast_ref::<storage::error::Error>(),
        Some(
            storage::error::Error::InvalidMIC
                | storage::error::Error::InvalidDevNonce
                | storage::error::Error::InvalidPayload(_)
                | storage::error::Error::FCntUpAlreadyUpdated(_)
        )
    )
}

pub fn record_failure() {
    let _ = WORK.try_with(|w| *w.failure.lock().unwrap() = Some("nested processing failed".into()));
}

pub fn validate_config() -> Result<()> {
    let c = config::get();
    if !c.network.durable_uplink.enabled {
        return Ok(());
    }
    anyhow::ensure!(
        (1..=100_000).contains(&c.network.durable_uplink.max_pending_rows),
        "Invalid durable intake row limit"
    );
    anyhow::ensure!(
        ((RESERVED_BYTES_PER_ITEM + admission_receipt::RESERVED_BYTES)..=8 * 1024 * 1024 * 1024)
            .contains(&c.network.durable_uplink.max_reserved_bytes),
        "Invalid durable reserved-byte bound"
    );
    anyhow::ensure!(
        (1..=8).contains(&c.network.durable_uplink.processing_workers),
        "Processing workers must be 1..8"
    );
    let window = c.network.durable_uplink.recovery_window;
    anyhow::ensure!(
        window >= Duration::from_secs(1)
            && window <= Duration::from_secs(30)
            && window.subsec_nanos() == 0,
        "Recovery window must be an integral 1..30 seconds"
    );
    for region in c
        .regions
        .iter()
        .filter(|r| c.network.enabled_regions.contains(&r.id))
    {
        let mqtt = &region.gateway.backend.mqtt;
        anyhow::ensure!(
            mqtt.qos == 1
                && !mqtt.clean_session
                && !mqtt.client_id.is_empty()
                && mqtt.session_expiry_interval == window,
            "Durable gateway delivery requires QoS 1, stable client identity and bounded persistent session"
        );
        anyhow::ensure!(
            mqtt.event_topic.is_empty(),
            "Receipt protocol requires canonical gateway event topics"
        );
        anyhow::ensure!(
            (1..=128).contains(&mqtt.channel_capacity),
            "Durable MQTT channel capacity must be 1..128"
        );
    }
    anyhow::ensure!(
        c.network.deduplication_delay >= Duration::from_millis(1)
            && c.network.deduplication_delay <= Duration::from_secs(2),
        "Durable collection delay must be 1ms..2s"
    );
    // The outbox's successful MQTT delivery means broker PUBACK, not local enqueue.
    anyhow::ensure!(
        c.integration.enabled == ["mqtt"] && c.integration.mqtt.qos == 1,
        "Durable processing requires the MQTT integration at QoS 1"
    );
    anyhow::ensure!(
        !c.gateway.allow_unknown_gateways,
        "Durable gateway wire identity requires registered gateways"
    );
    Ok(())
}

fn fingerprint(region: &str, event: &gw::UplinkFrame) -> Vec<u8> {
    let mut hash = Sha256::new();
    for value in [
        region.as_bytes(),
        &event
            .tx_info
            .as_ref()
            .map(Message::encode_to_vec)
            .unwrap_or_default(),
        &event.phy_payload,
    ] {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value);
    }
    hash.finalize().to_vec()
}

fn merge(frame: &mut gw::UplinkFrameSet, event: &gw::UplinkFrame) -> Result<()> {
    anyhow::ensure!(
        frame.phy_payload == event.phy_payload && frame.tx_info == event.tx_info,
        "Mismatched intake group"
    );
    let rx = event.rx_info.as_ref().context("Missing receiver facts")?;
    if !frame
        .rx_info
        .iter()
        .any(|v| v.gateway_id == rx.gateway_id && v.uplink_id == rx.uplink_id)
    {
        anyhow::ensure!(
            frame.rx_info.len() < MAX_RECEIVERS,
            "Receiver census limit exceeded"
        );
        frame.rx_info.push(rx.clone());
    }
    anyhow::ensure!(
        frame.encoded_len() <= MAX_BYTES,
        "Intake item byte limit exceeded"
    );
    Ok(())
}

#[derive(QueryableByName)]
struct Intake {
    #[diesel(sql_type = Text)]
    kind: String,
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Text)]
    region: String,
    #[diesel(sql_type = Text)]
    common_name: String,
    #[diesel(sql_type = Binary)]
    frame: Vec<u8>,
    #[diesel(sql_type = BigInt)]
    generation: i64,
    #[diesel(sql_type = Text)]
    state: String,
}
#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    count: i64,
}

/// Returns only after synchronous PostgreSQL commit (as configured on the server).
/// QoS 0 has no receipt/redelivery before this boundary; no RF zero-loss claim is made.
pub async fn admit(common: CommonName, region: &str, event: &gw::UplinkFrame) -> Result<Uuid> {
    admit_kind(common, region, event, "uplink", None, None).await
}

pub async fn admit_wire(
    common: CommonName,
    region: &str,
    event: &gw::UplinkFrame,
    json: bool,
) -> Result<Uuid> {
    admit_kind(common, region, event, "uplink", Some(json), None).await
}

pub async fn admit_ack(common: CommonName, region: &str, ack: &gw::DownlinkTxAck) -> Result<Uuid> {
    anyhow::ensure!(
        !ack.items.is_empty() && ack.items.len() <= 32,
        "Invalid TX ACK item count"
    );
    // Reuse the bounded intake envelope; kind is a separate persisted discriminator.
    let event = gw::UplinkFrame {
        phy_payload: ack.encode_to_vec(),
        tx_info: Some(Default::default()),
        rx_info: Some(gw::UplinkRxInfo {
            gateway_id: ack.gateway_id.clone(),
            uplink_id: ack.downlink_id,
            ..Default::default()
        }),
        ..Default::default()
    };
    admit_kind(common, region, &event, "txack", None, None).await
}

pub async fn admit_receipted(
    common: CommonName,
    region: &str,
    event: &gw::UplinkFrame,
    json: bool,
    request: &admission_receipt::Request,
) -> Result<admission_receipt::Receipt> {
    let mut normalized = event.clone();
    let rx = normalized.rx_info.as_mut().context("Missing reception")?;
    rx.metadata.insert(
        "ace_admission_delivery_id".into(),
        request.delivery_id.to_string(),
    );
    rx.metadata.insert(
        "ace_origin_created_ms".into(),
        request.created_ms.to_string(),
    );
    rx.metadata.insert(
        "ace_origin_deadline_ms".into(),
        request.deadline_ms.to_string(),
    );
    let id = admit_kind(
        common,
        region,
        &normalized,
        "uplink",
        Some(json),
        Some(request),
    )
    .await?;
    request.receipt(id)
}
pub async fn admit_ack_receipted(
    common: CommonName,
    region: &str,
    ack: &gw::DownlinkTxAck,
    request: &admission_receipt::Request,
) -> Result<admission_receipt::Receipt> {
    anyhow::ensure!(
        !ack.items.is_empty() && ack.items.len() <= 32,
        "Invalid TX ACK item count"
    );
    let event = gw::UplinkFrame {
        phy_payload: ack.encode_to_vec(),
        tx_info: Some(Default::default()),
        rx_info: Some(gw::UplinkRxInfo {
            gateway_id: ack.gateway_id.clone(),
            uplink_id: ack.downlink_id,
            ..Default::default()
        }),
        ..Default::default()
    };
    let id = admit_kind(common, region, &event, "txack", None, Some(request)).await?;
    request.receipt(id)
}

#[derive(QueryableByName)]
struct Identity {
    #[diesel(sql_type=Binary)]
    dev_eui: Vec<u8>,
}
#[derive(QueryableByName)]
struct StoredFrame {
    #[diesel(sql_type=Binary)]
    data: Vec<u8>,
}

async fn owners(kind: &str, event: &gw::UplinkFrame) -> Result<Vec<Vec<u8>>> {
    if kind == "txack" {
        let ack = gw::DownlinkTxAck::decode(event.phy_payload.as_slice())?;
        let rows = sql_query("SELECT data FROM durable_downlink_frame WHERE downlink_id=$1")
            .bind::<BigInt, _>(ack.downlink_id as i64)
            .load::<StoredFrame>(&mut get_async_db_conn().await?)
            .await?;
        let mut owners = Vec::new();
        if let Some(row) = rows.as_slice().first() {
            let stored = chirpstack_api::internal::DownlinkFrame::decode(row.data.as_slice())?;
            anyhow::ensure!(
                stored
                    .downlink_frame
                    .as_ref()
                    .map(|v| v.gateway_id.as_str())
                    == Some(ack.gateway_id.as_str()),
                "TX ACK gateway mismatch"
            );
            for eui in [stored.dev_eui, stored.dev_eui_relayed] {
                if !eui.is_empty() {
                    owners.push(eui);
                }
            }
        }
        return Ok(owners);
    }
    // Malformed/unsupported PHY remains retained for explicit rejection by the
    // processing path, but cannot claim an arbitrary device identity here.
    let Ok(phy) = lrwn::PhyPayload::from_slice(&event.phy_payload) else {
        return Ok(Vec::new());
    };
    match phy.payload {
        lrwn::Payload::JoinRequest(join) => Ok(vec![join.dev_eui.to_vec()]),
        lrwn::Payload::MACPayload(mac) => {
            let ids=sql_query("SELECT dev_eui FROM device WHERE dev_addr=$1 OR secondary_dev_addr=$1 ORDER BY dev_eui LIMIT 33")
                .bind::<Binary,_>(mac.fhdr.devaddr.to_vec()).load::<Identity>(&mut get_async_db_conn().await?).await?;
            anyhow::ensure!(ids.len() <= 32, "Device address candidate bound exceeded");
            Ok(ids.into_iter().map(|v| v.dev_eui).collect())
        }
        _ => Ok(Vec::new()),
    }
}

async fn admit_kind(
    common: CommonName,
    region: &str,
    event: &gw::UplinkFrame,
    kind: &str,
    wire_json: Option<bool>,
    request: Option<&admission_receipt::Request>,
) -> Result<Uuid> {
    anyhow::ensure!(
        !region.is_empty() && region.len() <= 128,
        "Invalid intake region"
    );
    anyhow::ensure!(
        event.encoded_len() <= MAX_BYTES && event.tx_info.is_some(),
        "Invalid/oversized uplink"
    );
    anyhow::ensure!(!event.phy_payload.is_empty(), "Empty PHY payload");
    let mut frame = gw::UplinkFrameSet {
        phy_payload: event.phy_payload.clone(),
        tx_info: event.tx_info.clone(),
        ..Default::default()
    };
    merge(&mut frame, event)?;
    let reception = if kind == "uplink" {
        event
            .rx_info
            .as_ref()
            .context("Missing reception")?
            .encode_to_vec()
    } else {
        event.phy_payload.clone()
    };
    if let Some(request) = request {
        anyhow::ensure!(
            request.gateway_id
                == event
                    .rx_info
                    .as_ref()
                    .context("Missing gateway")?
                    .gateway_id
                && request.event == if kind == "uplink" { "up" } else { "ack" },
            "Receipt event scope mismatch"
        );
    }

    let key = fingerprint(&format!("{kind}:{region}"), event);
    let mut owner_ids = owners(kind, event).await?;
    owner_ids.sort();
    owner_ids.dedup();
    let c = config::get();
    let delay = c.network.deduplication_delay.as_secs_f64();
    let window = (delay * 2.0).max(0.2);
    let limit = c.network.durable_uplink.max_pending_rows as i64;
    let byte_limit = c.network.durable_uplink.max_reserved_bytes;
    let mut conn = get_async_db_conn().await?;
    conn.transaction::<Uuid, anyhow::Error, _>(async |conn| {
        // Serializes admission capacity and group creation, not processing/dispatch.
        sql_query("SELECT pg_advisory_xact_lock($1)").bind::<BigInt,_>(ADMISSION_LOCK).execute(conn).await?;
        if let Some(request)=request {
            admission_receipt::prune(conn).await?;
            if let Some(id)=admission_receipt::existing(conn,region,request).await? { return Ok(id); }
            anyhow::ensure!(reception.len()<=admission_receipt::MAX_RECEPTION_BYTES,"Receipt reception facts exceed bound");
            admission_receipt::validate_new(conn,request,c.network.durable_uplink.recovery_window).await?;
        }
        if let Some(json)=wire_json {
            let id=lrwn::EUI64::from_str(&event.rx_info.as_ref().context("Missing gateway identity")?.gateway_id)?.to_vec();
            sql_query("INSERT INTO durable_gateway_wire(gateway_id,json) VALUES($1,$2) ON CONFLICT(gateway_id) DO UPDATE SET json=excluded.json")
                .bind::<Binary,_>(id).bind::<diesel::sql_types::Bool,_>(json).execute(conn).await?;
        }
        let existing = sql_query("SELECT id,kind,region,common_name,frame,generation,state FROM durable_uplink WHERE group_key=$1 AND group_until > clock_timestamp() ORDER BY created_at LIMIT 1 FOR UPDATE")
            .bind::<Binary,_>(&key).load::<Intake>(conn).await?;
        if let Some(row) = existing.as_slice().first() {
            if row.state == "pending" {
                let mut saved = gw::UplinkFrameSet::decode(row.frame.as_slice())?;
                merge(&mut saved, event)?;
                sql_query("UPDATE durable_uplink SET frame=$2 WHERE id=$1").bind::<SqlUuid,_>(row.id).bind::<Binary,_>(saved.encode_to_vec()).execute(conn).await?;
            }
            if let Some(request)=request { admission_receipt::insert(conn,region,request,row.id,&reception,c.network.durable_uplink.recovery_window).await?; }
            return Ok(row.id);
        }
        let count = sql_query("SELECT count(*) AS count FROM durable_uplink").get_result::<Count>(conn).await?.count;
        anyhow::ensure!(count < limit && (count as u64 + 1).checked_mul(RESERVED_BYTES_PER_ITEM).is_some_and(|v|v<=byte_limit.saturating_sub(admission_receipt::RESERVED_BYTES)), "Durable intake capacity reached; no pending work evicted");
        let id = Uuid::new_v4();
        sql_query("INSERT INTO durable_uplink(id,group_key,region,common_name,collect_until,group_until,available_at,frame,kind) VALUES($1,$2,$3,$4,clock_timestamp()+$5*interval '1 second',clock_timestamp()+$6*interval '1 second',clock_timestamp()+$5*interval '1 second',$7,$8)")
            .bind::<SqlUuid,_>(id).bind::<Binary,_>(&key).bind::<Text,_>(region).bind::<Text,_>(common.to_string()).bind::<diesel::sql_types::Double,_>(delay).bind::<diesel::sql_types::Double,_>(window).bind::<Binary,_>(frame.encode_to_vec()).bind::<Text,_>(kind).execute(conn).await?;
        for owner in &owner_ids {
            sql_query("INSERT INTO durable_uplink_owner(intake_id,owner) VALUES($1,$2)").bind::<SqlUuid,_>(id).bind::<Binary,_>(owner).execute(conn).await?;
        }
        if let Some(request)=request { admission_receipt::insert(conn,region,request,id,&reception,c.network.durable_uplink.recovery_window).await?; }
        Ok(id)
    }).await
}

async fn claim() -> Result<Option<Intake>> {
    let row = sql_query("UPDATE durable_uplink SET state='processing',generation=generation+1,attempts=attempts+1,lease_until=clock_timestamp()+$1*interval '1 second' WHERE id=(SELECT i.id FROM durable_uplink i WHERE ((i.state='pending' AND i.available_at<=clock_timestamp() AND i.collect_until<=clock_timestamp()) OR (i.state='processing' AND i.lease_until<clock_timestamp())) AND NOT EXISTS(SELECT 1 FROM durable_uplink_owner own JOIN durable_uplink_owner previous ON previous.owner=own.owner JOIN durable_uplink older ON older.id=previous.intake_id WHERE own.intake_id=i.id AND older.id<>i.id AND older.state IN ('pending','processing') AND (older.state='processing' OR (older.kind='txack' AND i.kind<>'txack') OR (older.kind=i.kind AND older.sequence<i.sequence))) ORDER BY i.sequence FOR UPDATE OF i SKIP LOCKED LIMIT 1) RETURNING id,kind,region,common_name,frame,generation,state")
        .bind::<BigInt,_>(LEASE_SECONDS).load::<Intake>(&mut get_async_db_conn().await?).await?;
    Ok(row.into_iter().next())
}

async fn fence(row: &Intake) -> Result<()> {
    let n = sql_query("SELECT count(*) AS count FROM (SELECT id FROM durable_uplink WHERE id=$1 AND generation=$2 AND state='processing' AND lease_until>clock_timestamp() FOR UPDATE) AS fenced")
        .bind::<SqlUuid,_>(row.id).bind::<BigInt,_>(row.generation).get_result::<Count>(&mut get_async_db_conn().await?).await?;
    anyhow::ensure!(n.count == 1, "Expired or superseded intake lease");
    Ok(())
}

async fn process(row: &Intake) -> Result<()> {
    let work = Work {
        id: row.id,
        failure: Mutex::new(None),
    };
    storage::postgres::work_transaction(WORK.scope(work, async {
        fence(row).await?;
        let frame=gw::UplinkFrameSet::decode(row.frame.as_slice())?;
        if row.kind=="txack" {
            let ack=gw::DownlinkTxAck::decode(frame.phy_payload.as_slice())?;
            Box::pin(crate::downlink::tx_ack::TxAck::_handle(ack.clone())).await?;
            downlink_ack(&ack).await?;
        } else {
            super::handle_uplink(CommonName::from_str(&row.common_name)?, &row.region, row.id, frame).await?;
        }
        let failure = WORK.with(|w| w.failure.lock().unwrap().take());
        anyhow::ensure!(failure.is_none(), "Outbox admission failed: {}", failure.unwrap_or_default());
        // Recheck time at commit; the row lock prevents a replacement while we run.
        fence(row).await?;
        sql_query("UPDATE durable_uplink SET state='complete',lease_until=NULL,last_error=NULL WHERE id=$1 AND generation=$2")
            .bind::<SqlUuid,_>(row.id).bind::<BigInt,_>(row.generation).execute(&mut get_async_db_conn().await?).await?;
        Ok(())
    })).await
}

async fn enqueue(
    kind: &str,
    application: Uuid,
    vars: serde_json::Value,
    payload: Vec<u8>,
) -> Result<()> {
    anyhow::ensure!(
        payload.len() <= MAX_BYTES && serde_json::to_vec(&vars)?.len() <= MAX_BYTES,
        "Outbox item exceeds byte bound"
    );
    let id = WORK
        .try_with(|w| w.id)
        .context("Outbox outside work transaction")?;
    let count = sql_query("SELECT count(*) AS count FROM durable_uplink_outbox WHERE intake_id=$1")
        .bind::<SqlUuid, _>(id)
        .get_result::<Count>(&mut get_async_db_conn().await?)
        .await?
        .count;
    anyhow::ensure!(count < 16, "Outbox item census exceeded");
    sql_query("INSERT INTO durable_uplink_outbox(id,intake_id,ordinal,kind,application_id,vars,payload) VALUES($1,$2,$3,$4,$5,$6,$7)")
        .bind::<SqlUuid,_>(Uuid::new_v4()).bind::<SqlUuid,_>(id).bind::<Integer,_>(count as i32).bind::<Text,_>(kind).bind::<SqlUuid,_>(application).bind::<Jsonb,_>(vars).bind::<Binary,_>(payload)
        .execute(&mut get_async_db_conn().await?).await?;
    Ok(())
}

pub async fn enqueue_event(
    kind: &str,
    application: Uuid,
    vars: &HashMap<String, String>,
    payload: &impl Message,
) {
    if let Err(e) = enqueue(
        kind,
        application,
        serde_json::json!(vars),
        payload.encode_to_vec(),
    )
    .await
    {
        WORK.with(|w| *w.failure.lock().unwrap() = Some(e.to_string()));
    }
}
pub async fn enqueue_downlink(region: &str, frame: &gw::DownlinkFrame) -> Result<()> {
    enqueue(
        "downlink",
        Uuid::nil(),
        serde_json::json!({"region":region,"gateway_id":frame.gateway_id,"downlink_id":frame.downlink_id}),
        frame.encode_to_vec(),
    )
    .await
}

pub async fn save_downlink_frame(frame: &chirpstack_api::internal::DownlinkFrame) -> Result<()> {
    let id = WORK
        .try_with(|w| w.id)
        .context("Durable downlink metadata requires worker scope (Class A)")?;
    anyhow::ensure!(
        frame.dev_eui.len() == 8 && frame.dev_eui_relayed.is_empty(),
        UnsupportedFlow
    );
    sql_query(
        "INSERT INTO durable_uplink_owner(intake_id,owner) VALUES($1,$2) ON CONFLICT DO NOTHING",
    )
    .bind::<SqlUuid, _>(id)
    .bind::<Binary, _>(&frame.dev_eui)
    .execute(&mut get_async_db_conn().await?)
    .await?;
    // Native device-row locks serialize competing flows. Refuse a second command
    // while the previous one's receiver disposition is still unresolved.
    let active=sql_query("SELECT count(*) AS count FROM durable_downlink_frame f JOIN durable_uplink_owner o ON o.intake_id=f.intake_id WHERE o.owner=$1")
        .bind::<Binary,_>(&frame.dev_eui).get_result::<Count>(&mut get_async_db_conn().await?).await?;
    anyhow::ensure!(active.count == 0, "Previous downlink remains unresolved");
    let data = frame.encode_to_vec();
    anyhow::ensure!(
        data.len() <= MAX_BYTES,
        "Downlink metadata byte bound exceeded"
    );
    let count =
        sql_query("SELECT count(*) AS count FROM durable_downlink_frame WHERE intake_id=$1")
            .bind::<SqlUuid, _>(id)
            .get_result::<Count>(&mut get_async_db_conn().await?)
            .await?;
    anyhow::ensure!(count.count < 16, "Downlink metadata census exceeded");
    sql_query("INSERT INTO durable_downlink_frame(downlink_id,intake_id,data) VALUES($1,$2,$3)")
        .bind::<BigInt, _>(frame.downlink_id as i64)
        .bind::<SqlUuid, _>(id)
        .bind::<Binary, _>(data)
        .execute(&mut get_async_db_conn().await?)
        .await?;
    Ok(())
}
pub async fn take_downlink_frame(id: u32) -> Result<chirpstack_api::internal::DownlinkFrame> {
    anyhow::ensure!(
        in_work(),
        "TX ACK metadata requires a recoverable work transaction"
    );
    let row = sql_query("DELETE FROM durable_downlink_frame WHERE downlink_id=$1 RETURNING data")
        .bind::<BigInt, _>(id as i64)
        .get_result::<StoredFrame>(&mut get_async_db_conn().await?)
        .await?;
    Ok(chirpstack_api::internal::DownlinkFrame::decode(
        row.data.as_slice(),
    )?)
}

#[derive(QueryableByName)]
struct Wire {
    #[diesel(sql_type=diesel::sql_types::Bool)]
    json: bool,
}
pub async fn gateway_json(id: &str) -> Result<bool> {
    let id = lrwn::EUI64::from_str(id)?.to_vec();
    let row = sql_query("SELECT json FROM durable_gateway_wire WHERE gateway_id=$1")
        .bind::<Binary, _>(id)
        .get_result::<Wire>(&mut get_async_db_conn().await?)
        .await?;
    Ok(row.json)
}

#[derive(QueryableByName)]
struct Outbox {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Text)]
    kind: String,
    #[diesel(sql_type = SqlUuid)]
    application_id: Uuid,
    #[diesel(sql_type = Jsonb)]
    vars: serde_json::Value,
    #[diesel(sql_type = Binary)]
    payload: Vec<u8>,
    #[diesel(sql_type = BigInt)]
    generation: i64,
}

async fn dispatch() -> Result<bool> {
    // Only the first unsent item of an intake may run. Different intakes may proceed.
    let rows = sql_query("UPDATE durable_uplink_outbox SET state=CASE WHEN kind='downlink' THEN 'ambiguous' ELSE 'sending' END,generation=generation+1,attempts=attempts+1,lease_until=clock_timestamp()+interval '30 seconds' WHERE id=(SELECT o.id FROM durable_uplink_outbox o WHERE ((o.state='pending' AND o.available_at<=clock_timestamp()) OR (o.state='sending' AND o.kind<>'downlink' AND o.lease_until<clock_timestamp())) AND NOT EXISTS(SELECT 1 FROM durable_uplink_outbox earlier WHERE earlier.intake_id=o.intake_id AND earlier.ordinal<o.ordinal AND earlier.state<>'sent') ORDER BY o.created_at,o.ordinal FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING id,kind,application_id,vars,payload,generation")
        .load::<Outbox>(&mut get_async_db_conn().await?).await?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(false);
    };
    let outcome = if row.kind == "downlink" {
        // Ambiguous is persisted BEFORE the external send. Never automatically
        // resend an uncertain RF command, even when this process dies here.
        let region = row.vars["region"]
            .as_str()
            .context("Missing downlink region")?;
        crate::gateway::backend::send_downlink(
            region,
            &gw::DownlinkFrame::decode(row.payload.as_slice())?,
        )
        .await
    } else {
        tokio::time::timeout(
            Duration::from_secs(20),
            integration::dispatch_durable_event(
                &row.kind,
                row.application_id,
                &serde_json::from_value(row.vars.clone())?,
                &row.payload,
            ),
        )
        .await
        .context("Outbox delivery timeout")?
    };
    match outcome {
        Ok(()) if row.kind == "downlink" => {
            // AsyncClient acceptance is not a receiver acknowledgement. Keep
            // the command ambiguous until a matching receiver TX ACK arrives.
        }
        Ok(()) => {
            sql_query("UPDATE durable_uplink_outbox SET state='sent',lease_until=NULL,last_error=NULL WHERE id=$1 AND generation=$2")
                .bind::<SqlUuid,_>(row.id).bind::<BigInt,_>(row.generation).execute(&mut get_async_db_conn().await?).await?;
        }
        Err(e) => {
            // Do not record credentials/payloads in diagnostic error text.
            warn!(id=%row.id, kind=%row.kind, "Durable delivery failed; work retained");
            sql_query("UPDATE durable_uplink_outbox SET state=CASE WHEN kind='downlink' THEN 'ambiguous' ELSE 'pending' END,available_at=clock_timestamp()+interval '1 second',last_error='delivery failed' WHERE id=$1 AND generation=$2 AND state IN ('sending','ambiguous')")
                .bind::<SqlUuid,_>(row.id).bind::<BigInt,_>(row.generation).execute(&mut get_async_db_conn().await?).await?;
            drop(e);
        }
    }
    Ok(true)
}

/// Existing authenticated gateway path supplies this observation. An OK ACK
/// means programmed by the receiver, not proof of RF emission or reception.
pub async fn downlink_ack(ack: &gw::DownlinkTxAck) -> Result<()> {
    if ack
        .items
        .iter()
        .filter(|v| v.status() == gw::TxAckStatus::Ok)
        .count()
        != 1
    {
        return Ok(());
    }
    sql_query("UPDATE durable_uplink_outbox SET state='sent',last_error=NULL,lease_until=NULL WHERE kind='downlink' AND state='ambiguous' AND vars->>'gateway_id'=$1 AND vars->>'downlink_id'=$2")
        .bind::<Text,_>(&ack.gateway_id).bind::<Text,_>(ack.downlink_id.to_string()).execute(&mut get_async_db_conn().await?).await?;
    Ok(())
}

async fn prune() -> Result<()> {
    // Completed payloads are retained through the bounded duplicate window.
    // Ambiguous, rejected and pending work is never removed automatically.
    let mut c = get_async_db_conn().await?;
    c.transaction::<(), anyhow::Error, _>(async |c| {
        sql_query("SELECT pg_advisory_xact_lock($1)").bind::<BigInt,_>(ADMISSION_LOCK).execute(c).await?;
        admission_receipt::prune(c).await?;
        sql_query("DELETE FROM durable_uplink_outbox o USING durable_uplink i WHERE i.id=o.intake_id AND i.state='complete' AND i.group_until<clock_timestamp() AND NOT EXISTS(SELECT 1 FROM durable_uplink_outbox pending WHERE pending.intake_id=i.id AND pending.state<>'sent')").execute(c).await?;
        sql_query("DELETE FROM durable_uplink i WHERE i.state='complete' AND i.group_until<clock_timestamp() AND NOT EXISTS(SELECT 1 FROM durable_uplink_outbox o WHERE o.intake_id=i.id) AND NOT EXISTS(SELECT 1 FROM durable_downlink_frame f WHERE f.intake_id=i.id)").execute(c).await?;
        Ok(())
    }).await
}

#[derive(Clone, Hash, PartialEq, Eq, prometheus_client::encoding::EncodeLabelSet, Debug)]
struct QueueLabels {
    queue: String,
    state: String,
}
struct QueueMetrics {
    items: prometheus_client::metrics::family::Family<
        QueueLabels,
        prometheus_client::metrics::gauge::Gauge,
    >,
    bytes: prometheus_client::metrics::family::Family<
        QueueLabels,
        prometheus_client::metrics::gauge::Gauge,
    >,
    age: prometheus_client::metrics::family::Family<
        QueueLabels,
        prometheus_client::metrics::gauge::Gauge,
    >,
    last_check: prometheus_client::metrics::gauge::Gauge,
}
static QUEUE_METRICS: std::sync::LazyLock<QueueMetrics> = std::sync::LazyLock::new(|| {
    let metrics = QueueMetrics {
        items: Default::default(),
        bytes: Default::default(),
        age: Default::default(),
        last_check: Default::default(),
    };
    crate::monitoring::prometheus::register(
        "durable_uplink_items",
        "Retained durable work by state",
        metrics.items.clone(),
    );
    crate::monitoring::prometheus::register(
        "durable_uplink_payload_bytes",
        "Retained durable payload bytes (excludes indexes/WAL)",
        metrics.bytes.clone(),
    );
    crate::monitoring::prometheus::register(
        "durable_uplink_oldest_age_seconds",
        "Age of oldest retained durable item",
        metrics.age.clone(),
    );
    crate::monitoring::prometheus::register(
        "durable_uplink_last_check_epoch_seconds",
        "Database time of last successful queue observation",
        metrics.last_check.clone(),
    );
    metrics
});
#[derive(QueryableByName)]
struct QueueObservation {
    #[diesel(sql_type=Text)]
    state: String,
    #[diesel(sql_type=BigInt)]
    count: i64,
    #[diesel(sql_type=BigInt)]
    bytes: i64,
    #[diesel(sql_type=BigInt)]
    age: i64,
}
async fn observe() -> Result<()> {
    for (queue, table, payload, states) in [
        (
            "intake",
            "durable_uplink",
            "octet_length(frame)",
            &["pending", "processing", "complete", "rejected"][..],
        ),
        (
            "outbox",
            "durable_uplink_outbox",
            "octet_length(payload)+pg_column_size(vars)",
            &["pending", "sending", "sent", "ambiguous", "expired"][..],
        ),
    ] {
        // Only constant internal identifiers are interpolated into this query.
        let rows=sql_query(format!("SELECT state,count(*)::bigint AS count,coalesce(sum({payload}),0)::bigint AS bytes,greatest(0,coalesce(extract(epoch from clock_timestamp()-min(created_at)),0))::bigint AS age FROM {table} GROUP BY state"))
            .load::<QueueObservation>(&mut get_async_db_conn().await?).await?;
        for state in states {
            let labels = QueueLabels {
                queue: queue.into(),
                state: (*state).into(),
            };
            let row = rows.iter().find(|r| r.state == *state);
            QUEUE_METRICS
                .items
                .get_or_create(&labels)
                .set(row.map_or(0, |r| r.count));
            QUEUE_METRICS
                .bytes
                .get_or_create(&labels)
                .set(row.map_or(0, |r| r.bytes));
            QUEUE_METRICS
                .age
                .get_or_create(&labels)
                .set(row.map_or(0, |r| r.age));
        }
    }
    let receipt_rows=sql_query("SELECT 'retained'::text AS state,count(*)::bigint AS count,coalesce(sum(pg_column_size(r)),0)::bigint AS bytes,greatest(0,coalesce(extract(epoch from clock_timestamp()-min(created_at)),0))::bigint AS age FROM durable_uplink_receipt r")
        .get_result::<QueueObservation>(&mut get_async_db_conn().await?).await?;
    let labels = QueueLabels {
        queue: "receipts".into(),
        state: "retained".into(),
    };
    QUEUE_METRICS
        .items
        .get_or_create(&labels)
        .set(receipt_rows.count);
    QUEUE_METRICS
        .bytes
        .get_or_create(&labels)
        .set(receipt_rows.bytes);
    QUEUE_METRICS
        .age
        .get_or_create(&labels)
        .set(receipt_rows.age);
    let now = sql_query("SELECT extract(epoch from clock_timestamp())::bigint AS count")
        .get_result::<Count>(&mut get_async_db_conn().await?)
        .await?;
    QUEUE_METRICS.last_check.set(now.count);
    Ok(())
}

pub fn start() {
    if !config::get().network.durable_uplink.enabled {
        return;
    }
    tokio::spawn(async {
        loop {
            if observe().await.is_err() || prune().await.is_err() {
                error!("Durable queue maintenance unavailable");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    for _ in 0..config::get().network.durable_uplink.processing_workers {
        tokio::spawn(async {
            loop {
                let result = async {
                if let Some(row) = claim().await? {
                    if let Err(error) = process(&row).await {
                        error!(id=%row.id, "Durable processing failed; item retained");
                        let state = if terminal_work_error(&error) { "rejected" } else { "pending" };
                        sql_query("UPDATE durable_uplink SET state=$3,available_at=clock_timestamp()+interval '1 second',lease_until=NULL,last_error='processing failed' WHERE id=$1 AND generation=$2 AND state='processing'")
                            .bind::<SqlUuid,_>(row.id).bind::<BigInt,_>(row.generation).bind::<Text,_>(state).execute(&mut get_async_db_conn().await?).await?;
                    }
                }
                Ok::<(),anyhow::Error>(())
            }.await;
                if result.is_err() {
                    error!("Durable intake worker unavailable");
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }
    tokio::spawn(async {
        loop {
            match dispatch().await {
                Ok(true) => continue,
                Ok(false) => (),
                Err(_) => error!("Durable delivery worker unavailable; items retained"),
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    fn event(gateway: &str, id: u32) -> gw::UplinkFrame {
        gw::UplinkFrame {
            phy_payload: vec![0x40, 1, 2, 3],
            tx_info: Some(Default::default()),
            rx_info: Some(gw::UplinkRxInfo {
                gateway_id: gateway.into(),
                uplink_id: id,
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    #[test]
    fn grouping_scopes_region_and_radio_metadata() {
        let a = event("a", 1);
        assert_eq!(
            fingerprint("region", &a),
            fingerprint("region", &event("b", 2))
        );
        assert_ne!(fingerprint("region", &a), fingerprint("other", &a));
        let mut b = a.clone();
        b.tx_info.as_mut().unwrap().frequency = 123;
        assert_ne!(fingerprint("region", &a), fingerprint("region", &b));
        b = a.clone();
        b.phy_payload.push(5);
        assert_ne!(fingerprint("region", &a), fingerprint("region", &b));
    }
    #[test]
    fn receiver_identity_is_deduplicated_and_bounded() {
        let a = event("a", 1);
        let mut set = gw::UplinkFrameSet {
            phy_payload: a.phy_payload.clone(),
            tx_info: a.tx_info.clone(),
            ..Default::default()
        };
        merge(&mut set, &a).unwrap();
        merge(&mut set, &a).unwrap();
        assert_eq!(1, set.rx_info.len());
        for i in 2..=MAX_RECEIVERS as u32 {
            merge(&mut set, &event("a", i)).unwrap();
        }
        assert!(merge(&mut set, &event("overflow", 1)).is_err());
        let mut b = a.clone();
        b.phy_payload.push(9);
        assert!(merge(&mut set, &b).is_err());
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
mod sql_tests;
