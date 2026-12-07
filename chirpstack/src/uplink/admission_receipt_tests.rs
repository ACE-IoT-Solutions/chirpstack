use super::*;
use crate::{config, storage, uplink::durable};
use chirpstack_api::gw;
use diesel_async::{AsyncConnection, SimpleAsyncConnection};
use prost::Message;
use rumqttc::v5::mqttbytes::v5::PublishProperties;

pub(crate) const GATEWAY: &str = "0102030405060708";
const PREFIX: &str = "us915_0";
const WINDOW: Duration = Duration::from_secs(5);

pub(crate) fn packet(gateway: &str) -> gw::UplinkFrame {
    gw::UplinkFrame {
        phy_payload: vec![0x40, 1, 2, 3],
        tx_info: Some(Default::default()),
        rx_info: Some(gw::UplinkRxInfo {
            gateway_id: gateway.into(),
            uplink_id: 1,
            ..Default::default()
        }),
        ..Default::default()
    }
}
pub(crate) fn publish(event: &gw::UplinkFrame, id: Uuid, deadline: i64) -> Publish {
    let mut p = Publish::new(
        format!(
            "{PREFIX}/gateway/{}/event/up",
            event.rx_info.as_ref().unwrap().gateway_id
        ),
        QoS::AtLeastOnce,
        event.encode_to_vec(),
        None,
    );
    p.properties = Some(PublishProperties {
        message_expiry_interval: Some(5),
        response_topic: Some(format!(
            "{PREFIX}/gateway/{}/command/admitted",
            event.rx_info.as_ref().unwrap().gateway_id
        )),
        correlation_data: Some(id.as_bytes().to_vec().into()),
        user_properties: vec![
            (DEADLINE_PROPERTY.into(), deadline.to_string()),
            (CREATED_PROPERTY.into(), (deadline - 5000).to_string()),
        ],
        ..Default::default()
    });
    p
}
fn request(p: &Publish) -> Request {
    Request::parse(p, PREFIX, GATEWAY, "up", WINDOW).unwrap()
}

#[test]
fn request_and_receipt_bind_exact_scope_and_wire() {
    let event = packet(GATEWAY);
    let id = Uuid::new_v4();
    let p = publish(&event, id, 6000);
    let req = request(&p);
    assert_eq!(req.delivery_id, id);
    assert_eq!(req.payload_sha256, Sha256::digest(&p.payload).to_vec());
    let intake = Uuid::new_v4();
    let r = serde_json::to_value(req.receipt(intake).unwrap()).unwrap();
    assert_eq!(
        r,
        serde_json::json!({"version":1,"status":"admitted","gateway_id":GATEWAY,"event":"up","delivery_id":id.to_string(),"payload_sha256":hex::encode(Sha256::digest(&p.payload)),"intake_id":intake.to_string(),"origin_deadline_ms":6000,"origin_created_ms":1000})
    );
    assert!(Request::parse(&p, "other", GATEWAY, "up", WINDOW).is_err());
    assert!(Request::parse(&p, PREFIX, "0202030405060708", "up", WINDOW).is_err());
    assert!(Request::parse(&p, PREFIX, GATEWAY, "ack", WINDOW).is_err());
    assert!(Request::parse(&p, PREFIX, GATEWAY, "stats", WINDOW).is_err());
    assert!(Request::parse(&p, "bad/#", GATEWAY, "up", WINDOW).is_err());
}
#[test]
fn malformed_or_unsafe_properties_are_refused() {
    let event = packet(GATEWAY);
    let p = publish(&event, Uuid::new_v4(), 6000);
    let valid = |p: &Publish| Request::parse(p, PREFIX, GATEWAY, "up", WINDOW).is_ok();
    let mut q = p.clone();
    q.retain = true;
    assert!(!valid(&q));
    for qos in [QoS::AtMostOnce, QoS::ExactlyOnce] {
        let mut q = p.clone();
        q.qos = qos;
        assert!(!valid(&q));
    }
    let mut q = p.clone();
    q.properties = None;
    assert!(!valid(&q));
    for topic in [
        "application/elsewhere/event/up",
        "us915_0/gateway/0202030405060708/command/admitted",
        "us915_0/gateway/+/command/admitted",
        "us915_0/gateway/0102030405060708/command/admitted/extra",
    ] {
        let mut q = p.clone();
        q.properties.as_mut().unwrap().response_topic = Some(topic.into());
        assert!(!valid(&q));
    }
    for n in [0, 15, 17] {
        let mut q = p.clone();
        q.properties.as_mut().unwrap().correlation_data = Some(vec![1; n].into());
        assert!(!valid(&q));
    }
    let mut q = p.clone();
    q.properties.as_mut().unwrap().correlation_data = Some(vec![0; 16].into());
    assert!(!valid(&q));
    for expiry in [None, Some(0), Some(6)] {
        let mut q = p.clone();
        q.properties.as_mut().unwrap().message_expiry_interval = expiry;
        assert!(!valid(&q));
    }
    for key in [DEADLINE_PROPERTY, CREATED_PROPERTY] {
        for value in ["0", "-1", "+6000", "06000", "6.0", "9223372036854775808"] {
            let mut q = p.clone();
            for (k, v) in &mut q.properties.as_mut().unwrap().user_properties {
                if k == key {
                    *v = value.into();
                }
            }
            assert!(!valid(&q));
        }
        let mut q = p.clone();
        q.properties
            .as_mut()
            .unwrap()
            .user_properties
            .retain(|(k, _)| k != key);
        assert!(!valid(&q));
        let mut q = p.clone();
        q.properties
            .as_mut()
            .unwrap()
            .user_properties
            .push((key.into(), "6000".into()));
        assert!(!valid(&q));
    }
    let mut q = p;
    q.payload = vec![0; 65537].into();
    assert!(!valid(&q));
}
#[test]
fn origin_deadline_is_finite_and_does_not_restart_on_retry() {
    let req = request(&publish(&packet(GATEWAY), Uuid::new_v4(), 6000));
    assert!(req.validate_new_at(1000, WINDOW).is_ok());
    assert!(req.validate_new_at(5999, WINDOW).is_ok());
    for now in [-1, 999, 6000, 6001, i64::MAX] {
        assert!(req.validate_new_at(now, WINDOW).is_err());
    }
}

pub(crate) async fn setup() -> Result<(String, config::Configuration)> {
    let dsn = std::env::var("ACE_DURABLE_TEST_DSN")?;
    anyhow::ensure!(
        dsn == "postgres://ace_patch_unit@127.0.0.1:25432/ace_durable_unit?sslmode=disable",
        "Refusing a non-fixture database"
    );
    let old = (*config::get()).clone();
    let schema = format!("ace_receipt_{}", Uuid::new_v4().simple());
    let mut c = config::Configuration::default();
    c.postgresql.dsn = format!("{dsn}&options=-csearch_path%3D{schema}");
    c.network.durable_uplink.enabled = true;
    config::set(c.clone());
    storage::postgres::setup(&c.postgresql)?;
    execute(&format!(
        "CREATE SCHEMA {schema};CREATE TABLE gateway(gateway_id bytea PRIMARY KEY)"
    ))
    .await?;
    execute(include_str!(
        "../../migrations_postgres/2026-12-07-000000_durable_uplink/up.sql"
    ))
    .await?;
    execute(include_str!(
        "../../migrations_postgres/2026-12-07-000001_durable_admission_receipts/up.sql"
    ))
    .await?;
    execute("INSERT INTO gateway VALUES(decode('0102030405060708','hex')), (decode('0202030405060708','hex'))").await?;
    Ok((schema, old))
}
pub(crate) async fn finish(schema: &str, old: config::Configuration) -> Result<()> {
    execute(&format!("DROP SCHEMA {schema} CASCADE")).await?;
    config::set(old);
    Ok(())
}
pub(crate) async fn execute(sql: &str) -> Result<()> {
    storage::get_async_db_conn()
        .await?
        .batch_execute(sql)
        .await?;
    Ok(())
}
pub(crate) async fn number(sql: &str) -> i64 {
    sql_query(sql)
        .get_result::<Number>(&mut storage::get_async_db_conn().await.unwrap())
        .await
        .unwrap()
        .value
}
pub(crate) async fn now() -> i64 {
    number("SELECT (extract(epoch FROM clock_timestamp())*1000)::bigint AS value").await
}

#[tokio::test]
#[ignore = "requires the explicitly owned PostgreSQL fixture"]
async fn ledger_commit_retry_retirement_and_bounds() -> Result<()> {
    let (schema, old) = setup().await?;
    let event = packet(GATEWAY);
    let id = Uuid::new_v4();
    let p = publish(&event, id, now().await + 4500);
    let req = request(&p);
    let first =
        durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &req)
            .await?;
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink").await,
        1
    );
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink_receipt").await,
        1
    );
    // Lose the collection window and retire the completed payload. A retry still
    // names the original committed intake rather than replaying business work.
    execute("UPDATE durable_uplink SET group_until=clock_timestamp()-interval '1 second',state='complete'").await?;
    assert_eq!(
        first,
        durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &req)
            .await?
    );
    execute("DELETE FROM durable_uplink").await?;
    assert_eq!(
        first,
        durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &req)
            .await?
    );
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink").await,
        0
    );
    // Same identity cannot change body, gateway, region, event or its deadline.
    let mut altered = event.clone();
    altered.rx_info.as_mut().unwrap().rssi = -60;
    let changed = request(&publish(&altered, id, req.deadline_ms));
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &altered,
            false,
            &changed
        )
        .await
        .is_err()
    );
    let mut changed = req.clone();
    changed.created_ms += 1;
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &event,
            false,
            &changed
        )
        .await
        .is_err()
    );
    let mut changed = req.clone();
    changed.deadline_ms += 1;
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &event,
            false,
            &changed
        )
        .await
        .is_err()
    );
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            "other",
            &event,
            false,
            &req
        )
        .await
        .is_err()
    );
    let mut changed = req.clone();
    changed.gateway_id = "0202030405060708".into();
    let other = packet(&changed.gateway_id);
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &other,
            false,
            &changed
        )
        .await
        .is_err()
    );
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink").await,
        0
    );
    // Existing custody can be confirmed even when a new request would violate
    // the currently tighter window. It never refreshes stored identity/retention.
    let mut c = (*config::get()).clone();
    c.network.durable_uplink.recovery_window = Duration::from_secs(1);
    config::set(c.clone());
    assert!(
        req.validate_new_at(now().await, Duration::from_secs(1))
            .is_err()
    );
    assert_eq!(
        first,
        durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &req)
            .await?
    );
    c.network.durable_uplink.recovery_window = WINDOW;
    config::set(c.clone());
    for deadline in [now().await - 1, now().await + 6000] {
        let bad = request(&publish(&event, Uuid::new_v4(), deadline));
        assert!(
            durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &bad)
                .await
                .is_err()
        );
    }
    // Two concurrent retries reserve one item and return one durable identity.
    execute("DELETE FROM durable_uplink_receipt").await?;
    let req = request(&publish(&event, Uuid::new_v4(), now().await + 4500));
    let (a, b) = tokio::join!(
        durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &req),
        durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &req)
    );
    assert_eq!(a?, b?);
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink").await,
        1
    );
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink_receipt").await,
        1
    );
    execute("UPDATE durable_uplink SET group_until=clock_timestamp()+interval '1 minute'").await?;
    for _ in 1..32 {
        let r = request(&publish(&event, Uuid::new_v4(), now().await + 4500));
        durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &r)
            .await?;
    }
    let mut new_fact = event.clone();
    new_fact.rx_info.as_mut().unwrap().uplink_id = 2;
    let over = request(&publish(&new_fact, Uuid::new_v4(), now().await + 4500));
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &new_fact,
            true,
            &over
        )
        .await
        .is_err()
    );
    #[derive(QueryableByName)]
    struct Frame {
        #[diesel(sql_type=Binary)]
        frame: Vec<u8>,
    }
    let row = sql_query("SELECT frame FROM durable_uplink")
        .get_result::<Frame>(&mut storage::get_async_db_conn().await?)
        .await?;
    assert_eq!(
        gw::UplinkFrameSet::decode(row.frame.as_slice())?
            .rx_info
            .len(),
        1,
        "failed receipt insert rolls back collection update"
    );
    assert!(
        !durable::gateway_json(GATEWAY).await?,
        "failed insert rolls back wire identity too"
    );
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink_receipt").await,
        32
    );
    // Full global ledger refuses new custody but still confirms a known origin.
    sql_query("DELETE FROM durable_uplink_receipt WHERE delivery_id<>$1")
        .bind::<SqlUuid, _>(req.delivery_id)
        .execute(&mut storage::get_async_db_conn().await?)
        .await?;
    execute("INSERT INTO durable_uplink_receipt(delivery_id,gateway_id,region,event,payload_sha256,origin_deadline_ms,intake_id,reception,retain_until,origin_created_ms) SELECT gen_random_uuid(),decode('0102030405060708','hex'),'us915_0','up',decode(repeat('00',32),'hex'),1,gen_random_uuid(),''::bytea,clock_timestamp()+interval '20 seconds',1 FROM generate_series(1,4095)").await?;
    let fresh = request(&publish(&event, Uuid::new_v4(), now().await + 4500));
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &event,
            false,
            &fresh
        )
        .await
        .is_err()
    );
    durable::admit_receipted(lrwn::region::CommonName::US915, PREFIX, &event, false, &req).await?;
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink_receipt").await,
        4096
    );
    execute("UPDATE durable_uplink_receipt SET retain_until=clock_timestamp()-interval '1 second'")
        .await?;
    let mut conn = storage::get_async_db_conn().await?;
    prune(&mut conn).await?;
    drop(conn);
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink_receipt").await,
        0
    );
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink").await,
        1,
        "receipt retention never evicts unfinished intake"
    );
    let bad_policy: Result<()> = storage::get_async_db_conn()
        .await?
        .transaction(async |conn| {
            conn.batch_execute("SET LOCAL synchronous_commit=off")
                .await?;
            ensure_commit_policy(conn).await
        })
        .await;
    assert!(bad_policy.is_err());
    let mut huge = event.clone();
    huge.rx_info
        .as_mut()
        .unwrap()
        .metadata
        .insert("blob".into(), "x".repeat(5000));
    let too_large = request(&publish(&huge, Uuid::new_v4(), now().await + 4500));
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &huge,
            false,
            &too_large
        )
        .await
        .is_err()
    );
    // Ledger reservation is included in the existing total ceiling, not extra
    // unbounded storage beside the intake quota.
    c.network.durable_uplink.max_pending_rows = 100;
    c.network.durable_uplink.max_reserved_bytes = RESERVED_BYTES + 65536 * 49;
    config::set(c.clone());
    let mut another = event.clone();
    another.phy_payload.push(9);
    let over_budget = request(&publish(&another, Uuid::new_v4(), now().await + 4500));
    assert!(
        durable::admit_receipted(
            lrwn::region::CommonName::US915,
            PREFIX,
            &another,
            false,
            &over_budget
        )
        .await
        .is_err()
    );
    c.network.durable_uplink.max_reserved_bytes = 512 * 1024 * 1024;
    config::set(c);
    let ack = gw::DownlinkTxAck {
        gateway_id: GATEWAY.into(),
        downlink_id: 42,
        items: vec![gw::DownlinkTxAckItem {
            status: gw::TxAckStatus::Ok.into(),
        }],
        ..Default::default()
    };
    let mut wire = publish(&event, Uuid::new_v4(), now().await + 4500);
    wire.topic = format!("{PREFIX}/gateway/{GATEWAY}/event/ack").into();
    wire.payload = ack.encode_to_vec().into();
    let ack_request = Request::parse(&wire, PREFIX, GATEWAY, "ack", WINDOW)?;
    let first_ack =
        durable::admit_ack_receipted(lrwn::region::CommonName::US915, PREFIX, &ack, &ack_request)
            .await?;
    assert_eq!(
        first_ack,
        durable::admit_ack_receipted(lrwn::region::CommonName::US915, PREFIX, &ack, &ack_request)
            .await?
    );
    assert_eq!(
        number("SELECT count(*) AS value FROM durable_uplink WHERE kind='txack'").await,
        1
    );
    finish(&schema, old).await
}
