//! Inert SQL contract tests against a dedicated, empty development database.
//! These mutate synthetic queue rows; they do not kill a service, send a frame,
//! reset any LoRaWAN identity or qualify HA/fault/RF acceptance.
use super::*;
use diesel_async::SimpleAsyncConnection;

async fn number(sql: &str) -> i64 {
    sql_query(sql)
        .get_result::<Count>(&mut get_async_db_conn().await.unwrap())
        .await
        .unwrap()
        .count
}
async fn execute(sql: &str) {
    get_async_db_conn()
        .await
        .unwrap()
        .batch_execute(sql)
        .await
        .unwrap();
}
fn packet(gateway: &str, id: u32) -> gw::UplinkFrame {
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
async fn make_due() {
    execute("UPDATE durable_uplink SET collect_until=clock_timestamp()-interval '1 second',available_at=clock_timestamp()-interval '1 second'").await;
}

struct AckThenSendError;
#[async_trait::async_trait]
impl crate::gateway::backend::GatewayBackend for AckThenSendError {
    async fn send_downlink(&self, frame: &gw::DownlinkFrame) -> Result<()> {
        downlink_ack(&gw::DownlinkTxAck {
            gateway_id: frame.gateway_id.clone(),
            downlink_id: frame.downlink_id,
            items: vec![gw::DownlinkTxAckItem {
                status: gw::TxAckStatus::Ok.into(),
            }],
            ..Default::default()
        })
        .await?;
        Err(anyhow!("inert sender error after receiver acknowledgement"))
    }
    async fn send_configuration(&self, _: &gw::GatewayConfiguration) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires the explicitly owned PostgreSQL fixture; see docs/durable-uplink.md"]
async fn sql_contract() -> Result<()> {
    let dsn = std::env::var("ACE_DURABLE_TEST_DSN")?;
    anyhow::ensure!(
        dsn == "postgres://ace_patch_unit@127.0.0.1:25432/ace_durable_unit?sslmode=disable",
        "Refusing any database other than the dedicated loopback fixture"
    );
    let schema = format!("ace_unit_{}", Uuid::new_v4().simple());
    let mut conf = config::Configuration::default();
    conf.postgresql.dsn = format!("{dsn}&options=-csearch_path%3D{schema}");
    conf.network.durable_uplink.max_pending_rows = 2;
    config::set(conf.clone());
    storage::postgres::setup(&conf.postgresql)?;
    execute(&format!("CREATE SCHEMA {schema}")).await;
    execute("CREATE TABLE gateway(gateway_id bytea primary key)").await;
    execute(include_str!(
        "../../migrations_postgres/2026-12-07-000000_durable_uplink/up.sql"
    ))
    .await;
    execute(include_str!(
        "../../migrations_postgres/2026-12-07-000001_durable_admission_receipts/up.sql"
    ))
    .await;
    execute("CREATE TABLE marker(id integer primary key, counter integer not null);INSERT INTO marker VALUES(1,0)").await;

    // Collection waits outside a transaction, groups receivers, and never uses
    // a permanent PHY hash to suppress a future legitimate transmission.
    let id = admit(CommonName::EU868, "eu868", &packet("a", 1)).await?;
    assert!(claim().await?.is_none());
    assert_eq!(
        id,
        admit(CommonName::EU868, "eu868", &packet("b", 2)).await?
    );
    assert_eq!(
        id,
        admit(CommonName::EU868, "eu868", &packet("b", 2)).await?
    );
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink").await,
        1
    );
    let saved =
        sql_query("SELECT id,kind,region,common_name,frame,generation,state FROM durable_uplink")
            .get_result::<Intake>(&mut get_async_db_conn().await?)
            .await?;
    assert_eq!(
        gw::UplinkFrameSet::decode(saved.frame.as_slice())?
            .rx_info
            .len(),
        2
    );
    make_due().await;
    let row = claim().await?.unwrap();
    assert_eq!(row.id, id);
    assert_eq!(row.generation, 1);
    assert!(claim().await?.is_none());

    // Session-like state and the actual outbox share the same connection and
    // rollback boundary, including nested storage transactions.
    let rollback: Result<()> = storage::postgres::work_transaction(WORK.scope(
        Work {
            id,
            failure: Mutex::new(None),
        },
        async {
            fence(&row).await?;
            execute("UPDATE marker SET counter=1 WHERE id=1").await;
            enqueue("uplink", Uuid::new_v4(), serde_json::json!({}), vec![1]).await?;
            assert_eq!(
                number("SELECT counter::bigint AS count FROM marker WHERE id=1").await,
                1
            );
            let observed = tokio::spawn(async {
                number("SELECT counter::bigint AS count FROM marker WHERE id=1").await
            })
            .await?;
            assert_eq!(
                observed, 0,
                "spawned tasks must not inherit worker connection"
            );
            Err(anyhow!("synthetic transaction rollback"))
        },
    ))
    .await;
    assert!(rollback.is_err());
    assert_eq!(
        number("SELECT counter::bigint AS count FROM marker WHERE id=1").await,
        0
    );
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox").await,
        0
    );

    // Cancellation leaves an open-transaction connection unusable to the pool.
    let cancelled = tokio::time::timeout(
        Duration::from_millis(100),
        storage::postgres::work_transaction(async {
            execute("UPDATE marker SET counter=9 WHERE id=1").await;
            std::future::pending::<Result<()>>().await
        }),
    )
    .await;
    assert!(cancelled.is_err());
    assert_eq!(
        number("SELECT counter::bigint AS count FROM marker WHERE id=1").await,
        0
    );

    // Expired lease is reclaimable. An older generation cannot mutate state.
    execute("UPDATE durable_uplink SET lease_until=clock_timestamp()-interval '1 second'").await;
    let replacement = claim().await?.unwrap();
    assert_eq!(replacement.id, id);
    assert_eq!(replacement.generation, 2);
    let stale = storage::postgres::work_transaction(async { fence(&row).await }).await;
    assert!(stale.is_err());
    storage::postgres::work_transaction(WORK.scope(
        Work {
            id,
            failure: Mutex::new(None),
        },
        async {
            fence(&replacement).await?;
            execute("UPDATE marker SET counter=1 WHERE id=1").await;
            enqueue("uplink", Uuid::new_v4(), serde_json::json!({}), vec![1]).await?;
            execute("UPDATE durable_uplink SET state='complete'").await;
            Ok(())
        },
    ))
    .await?;
    assert_eq!(
        number("SELECT counter::bigint AS count FROM marker WHERE id=1").await,
        1
    );
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox").await,
        1
    );
    prune().await?;
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink").await,
        1,
        "unsent output must retain intake"
    );
    execute("UPDATE durable_uplink_outbox SET state='sent';UPDATE durable_uplink SET group_until=clock_timestamp()-interval '1 second'").await;
    prune().await?;
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink").await,
        0
    );
    let next = admit(CommonName::EU868, "eu868", &packet("a", 1)).await?;
    assert_ne!(
        id, next,
        "same PHY outside the collection window creates new work"
    );

    // Capacity is serialized across concurrent admissions. No accepted row is
    // evicted when the next sender meets the bound.
    let mut altered = packet("a", 2);
    altered.phy_payload.push(1);
    let mut other = altered.clone();
    other.phy_payload.push(2);
    let (a, b) = tokio::join!(
        admit(CommonName::EU868, "eu868", &altered),
        admit(CommonName::EU868, "eu868", &other)
    );
    assert_ne!(a.is_ok(), b.is_ok());
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink").await,
        2
    );

    // Candidate ownership orders work for one device even across independent
    // worker claims. ACK bookkeeping has priority over waiting new uplinks.
    let rows=sql_query("SELECT id,kind,region,common_name,frame,generation,state FROM durable_uplink ORDER BY sequence").load::<Intake>(&mut get_async_db_conn().await?).await?;
    for queued in &rows {
        sql_query("INSERT INTO durable_uplink_owner(intake_id,owner) VALUES($1,$2)")
            .bind::<SqlUuid, _>(queued.id)
            .bind::<Binary, _>(vec![1u8; 8])
            .execute(&mut get_async_db_conn().await?)
            .await?;
    }
    make_due().await;
    let first = claim().await?.unwrap();
    assert_eq!(first.id, next);
    assert!(
        claim().await?.is_none(),
        "later work for same owner must wait"
    );
    execute("UPDATE durable_uplink SET state='complete'").await;

    // Downlink metadata is SQL-backed, shares the worker's rollback boundary,
    // and cannot be consumed by an unscoped detached task.
    let saved_frame = chirpstack_api::internal::DownlinkFrame {
        downlink_id: 42,
        dev_eui: vec![1u8; 8],
        downlink_frame: Some(gw::DownlinkFrame {
            gateway_id: "0123456789abcdef".into(),
            downlink_id: 42,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(save_downlink_frame(&saved_frame).await.is_err());
    storage::postgres::work_transaction(WORK.scope(
        Work {
            id: next,
            failure: Mutex::new(None),
        },
        async { save_downlink_frame(&saved_frame).await },
    ))
    .await?;
    let mut overlapping = saved_frame.clone();
    overlapping.downlink_id = 43;
    let overlap = storage::postgres::work_transaction(WORK.scope(
        Work {
            id: next,
            failure: Mutex::new(None),
        },
        async { save_downlink_frame(&overlapping).await },
    ))
    .await;
    assert!(
        overlap.is_err(),
        "Unresolved command must block a second dispatch for that device"
    );
    let removed: Result<()> = storage::postgres::work_transaction(WORK.scope(
        Work {
            id: next,
            failure: Mutex::new(None),
        },
        async {
            assert_eq!(take_downlink_frame(42).await?, saved_frame);
            Err(anyhow!("synthetic TX ACK bookkeeping rollback"))
        },
    ))
    .await;
    assert!(removed.is_err());
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_downlink_frame").await,
        1
    );
    assert!(take_downlink_frame(42).await.is_err());

    // Outbox limits poison the entire worker transaction, never just its event.
    let oversized = WORK
        .scope(
            Work {
                id: next,
                failure: Mutex::new(None),
            },
            async {
                storage::postgres::work_transaction(async {
                    enqueue_event(
                        "uplink",
                        Uuid::new_v4(),
                        &HashMap::new(),
                        &gw::UplinkFrame {
                            phy_payload: vec![0; MAX_BYTES + 1],
                            ..Default::default()
                        },
                    )
                    .await;
                    anyhow::ensure!(
                        WORK.with(|w| w.failure.lock().unwrap().is_none()),
                        "outbox failure"
                    );
                    Ok(())
                })
                .await
            },
        )
        .await;
    assert!(oversized.is_err());
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox").await,
        0
    );

    // Persisted ambiguity prevents automatic retries of an uncertain downlink.
    // No backend is configured here, so this is an inert failed dispatch control.
    storage::postgres::work_transaction(WORK.scope(
        Work {
            id: next,
            failure: Mutex::new(None),
        },
        async {
            enqueue_downlink(
                "inert",
                &gw::DownlinkFrame {
                    gateway_id: "0123456789abcdef".into(),
                    downlink_id: 42,
                    ..Default::default()
                },
            )
            .await
        },
    ))
    .await?;
    assert!(dispatch().await?);
    assert!(!dispatch().await?);
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox WHERE state='ambiguous'").await,
        1
    );
    let mut ack = gw::DownlinkTxAck {
        gateway_id: "ffffffffffffffff".into(),
        downlink_id: 42,
        items: vec![gw::DownlinkTxAckItem {
            status: gw::TxAckStatus::Ok.into(),
        }],
        ..Default::default()
    };
    downlink_ack(&ack).await?;
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox WHERE state='ambiguous'").await,
        1
    );
    ack.gateway_id = "0123456789abcdef".into();
    ack.items.clear();
    downlink_ack(&ack).await?;
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox WHERE state='ambiguous'").await,
        1
    );
    ack.items.push(gw::DownlinkTxAckItem {
        status: gw::TxAckStatus::Ok.into(),
    });
    let mut bad_ack = ack.clone();
    bad_ack.gateway_id = "ffffffffffffffff".into();
    assert!(
        admit_ack(CommonName::EU868, "eu868", &bad_ack)
            .await
            .is_err()
    );
    // Free one inert completed slot so the bounded ACK can be admitted.
    sql_query("DELETE FROM durable_uplink WHERE id<>$1")
        .bind::<SqlUuid, _>(next)
        .execute(&mut get_async_db_conn().await?)
        .await?;
    let ack_id = admit_ack(CommonName::EU868, "eu868", &ack).await?;
    make_due().await;
    let ack_claim = claim().await?.unwrap();
    assert_eq!(ack_claim.id, ack_id);
    assert_eq!(ack_claim.kind, "txack");
    storage::postgres::work_transaction(WORK.scope(
        Work {
            id: ack_id,
            failure: Mutex::new(None),
        },
        async {
            fence(&ack_claim).await?;
            assert_eq!(take_downlink_frame(42).await?, saved_frame);
            downlink_ack(&ack).await?;
            Ok(())
        },
    ))
    .await?;
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox WHERE state='sent'").await,
        1
    );
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_downlink_frame").await,
        0
    );

    // A confirmed receiver ACK racing a sender error must remain confirmed.
    // This in-process backend is an inert protocol-ordering control, not a fault.
    execute("DELETE FROM durable_uplink_outbox").await;
    crate::gateway::backend::set_backend("ack-race", Box::new(AckThenSendError)).await;
    storage::postgres::work_transaction(WORK.scope(
        Work {
            id: next,
            failure: Mutex::new(None),
        },
        async {
            enqueue_downlink(
                "ack-race",
                &gw::DownlinkFrame {
                    gateway_id: "0123456789abcdef".into(),
                    downlink_id: 99,
                    ..Default::default()
                },
            )
            .await
        },
    ))
    .await?;
    assert!(dispatch().await?);
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox WHERE state='sent'").await,
        1,
        "sender error cannot overwrite a confirmed receiver disposition"
    );

    // Bounded worker configuration is enforced before service activation.
    conf.network.durable_uplink.enabled = true;
    conf.integration.enabled = vec!["mqtt".into()];
    conf.integration.mqtt.qos = 1;
    config::set(conf.clone());
    validate_config()?;
    conf.network.durable_uplink.processing_workers = 0;
    config::set(conf.clone());
    assert!(validate_config().is_err());
    conf.network.durable_uplink.processing_workers = 9;
    config::set(conf.clone());
    assert!(validate_config().is_err());
    conf.network.durable_uplink.processing_workers = 2;
    conf.network.durable_uplink.enabled = false;
    config::set(conf.clone());

    // Byte reservation is an independent admission limit, not a reported metric.
    conf.network.durable_uplink.max_pending_rows = 100;
    conf.network.durable_uplink.max_reserved_bytes = RESERVED_BYTES_PER_ITEM;
    config::set(conf.clone());
    let mut over_bytes = packet("a", 99);
    over_bytes.phy_payload.push(77);
    assert!(
        admit(CommonName::EU868, "eu868", &over_bytes)
            .await
            .is_err()
    );
    conf.network.durable_uplink.max_reserved_bytes = 512 * 1024 * 1024;
    config::set(conf.clone());

    execute("INSERT INTO gateway(gateway_id) VALUES(decode('0123456789abcdef','hex'))").await;
    let mut wire_packet = packet("0123456789abcdef", 101);
    wire_packet.phy_payload.push(88);
    let wire_id = admit_wire(CommonName::EU868, "eu868", &wire_packet, true).await?;
    assert!(gateway_json("0123456789abcdef").await?);
    assert_eq!(
        wire_id,
        admit_wire(CommonName::EU868, "eu868", &wire_packet, false).await?
    );
    assert!(!gateway_json("0123456789abcdef").await?);
    execute("DELETE FROM gateway").await;
    assert!(
        gateway_json("0123456789abcdef").await.is_err(),
        "Missing wire identity cannot fall back to another node's volatile cache"
    );
    execute(&format!("DROP SCHEMA {schema} CASCADE")).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires the explicitly owned PostgreSQL/Valkey fixtures"]
async fn native_handler_transaction() -> Result<()> {
    // Real native LoRaWAN validation and storage path, with in-process gateway
    // and integration mocks. No RF, live receiver or retained cluster traffic.
    anyhow::ensure!(
        std::env::var("TEST_POSTGRESQL_DSN")?
            == "postgres://ace_patch_unit@127.0.0.1:25432/ace_upstream_final?sslmode=disable",
        "Refusing non-fixture database"
    );
    anyhow::ensure!(
        std::env::var("TEST_REDIS_URL")? == "redis://127.0.0.1:26379",
        "Refusing non-fixture Redis"
    );
    let _guard = crate::test::prepare().await;
    use crate::storage::{application, device, device_profile, gateway, tenant};
    use chirpstack_api::{common, integration as events, internal};
    use lrwn::{DevAddr, EUI64};
    integration::set_mock().await;
    integration::mock::reset().await;
    crate::gateway::backend::set_backend(
        "eu868",
        Box::new(crate::gateway::backend::mock::Backend {}),
    )
    .await;
    let tenant = tenant::create(tenant::Tenant {
        name: "durable-unit".into(),
        can_have_gateways: true,
        ..Default::default()
    })
    .await?;
    let gateway = gateway::create(gateway::Gateway {
        gateway_id: EUI64::from_be_bytes([1, 2, 3, 4, 5, 6, 7, 8]),
        tenant_id: tenant.id,
        name: "durable-unit".into(),
        ..Default::default()
    })
    .await?;
    let app = application::create(application::Application {
        tenant_id: tenant.id,
        name: "durable-unit".into(),
        ..Default::default()
    })
    .await?;
    let profile = device_profile::create(device_profile::DeviceProfile {
        tenant_id: Some(tenant.id),
        name: "durable-unit".into(),
        region: CommonName::EU868,
        mac_version: lrwn::region::MacVersion::LORAWAN_1_0_4,
        reg_params_revision: lrwn::region::Revision::RP002_1_0_3,
        supports_otaa: true,
        ..Default::default()
    })
    .await?;
    // Public upstream unit vector; no retained device/root/session keys are read.
    let key = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
    let session = internal::DeviceSession {
        mac_version: common::MacVersion::Lorawan104.into(),
        dev_addr: vec![1, 2, 3, 4],
        f_nwk_s_int_key: key.clone(),
        s_nwk_s_int_key: key.clone(),
        nwk_s_enc_key: key,
        app_s_key: Some(common::KeyEnvelope {
            kek_label: "".into(),
            aes_key: vec![16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1],
        }),
        n_f_cnt_down: 5,
        enabled_uplink_channel_indices: vec![0, 1, 2],
        rx1_delay: 1,
        rx2_frequency: 869525000,
        region_config_id: "eu868".into(),
        ..Default::default()
    };
    let dev = device::create(device::Device {
        dev_eui: EUI64::from_be_bytes([2, 2, 3, 4, 5, 6, 7, 8]),
        application_id: app.id,
        device_profile_id: profile.id,
        name: "durable-unit".into(),
        enabled_class: device::DeviceClass::A,
        dev_addr: Some(DevAddr::from_be_bytes([1, 2, 3, 4])),
        f_cnt_up: 8,
        device_session: Some(session.clone().into()),
        ..Default::default()
    })
    .await?;
    let phy = lrwn::PhyPayload {
        mhdr: lrwn::MHDR {
            f_type: lrwn::FType::UnconfirmedDataUp,
            major: lrwn::Major::LoRaWANR1,
        },
        payload: lrwn::Payload::MACPayload(lrwn::MACPayload {
            fhdr: lrwn::FHDR {
                devaddr: DevAddr::from_be_bytes([1, 2, 3, 4]),
                f_cnt: 10,
                ..Default::default()
            },
            f_port: Some(1),
            frm_payload: Some(lrwn::FRMPayload::Raw(vec![1, 2, 3, 4])),
        }),
        mic: Some([104, 147, 35, 121]),
    };
    let mut tx = gw::UplinkTxInfo {
        frequency: 868100000,
        ..Default::default()
    };
    super::super::helpers::set_uplink_modulation("eu868", &mut tx, 0)?;
    let event = gw::UplinkFrame {
        phy_payload: phy.to_vec()?,
        tx_info: Some(tx),
        rx_info: Some(gw::UplinkRxInfo {
            gateway_id: gateway.gateway_id.to_string(),
            ns_time: Some(chrono::Utc::now().into()),
            location: Some(Default::default()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let old_conf = config::get();
    let mut conf = (*old_conf).clone();
    conf.network.durable_uplink.enabled = true;
    config::set(conf);
    let mut wire = rumqttc::v5::mqttbytes::v5::Publish::new(
        format!("eu868/gateway/{}/event/up", gateway.gateway_id),
        rumqttc::v5::mqttbytes::QoS::AtLeastOnce,
        event.encode_to_vec(),
        None,
    );
    let deadline = super::super::admission_receipt::tests::now().await + 4500;
    wire.properties = Some(rumqttc::v5::mqttbytes::v5::PublishProperties {
        message_expiry_interval: Some(5),
        response_topic: Some(format!(
            "eu868/gateway/{}/command/admitted",
            gateway.gateway_id
        )),
        correlation_data: Some(Uuid::new_v4().as_bytes().to_vec().into()),
        user_properties: vec![
            ("ace-origin-deadline-ms".into(), deadline.to_string()),
            (
                "ace-origin-created-ms".into(),
                (deadline - 5000).to_string(),
            ),
        ],
        ..Default::default()
    });
    let request = super::super::admission_receipt::Request::parse(
        &wire,
        "eu868",
        &gateway.gateway_id.to_string(),
        "up",
        Duration::from_secs(5),
    )?;
    let admission = admit_receipted(CommonName::EU868, "eu868", &event, false, &request).await?;
    let id = Uuid::parse_str(&admission.intake_id)?;
    sql_query("UPDATE durable_uplink SET collect_until=clock_timestamp()-interval '1 second',available_at=clock_timestamp()-interval '1 second' WHERE id=$1").bind::<SqlUuid,_>(id).execute(&mut get_async_db_conn().await?).await?;
    let row = claim().await?.unwrap();
    assert_eq!(row.id, id);
    let rollback: Result<()> = storage::postgres::work_transaction(WORK.scope(
        Work {
            id,
            failure: Mutex::new(None),
        },
        async {
            fence(&row).await?;
            super::super::handle_uplink(
                CommonName::EU868,
                "eu868",
                id,
                gw::UplinkFrameSet::decode(row.frame.as_slice())?,
            )
            .await?;
            assert_eq!(device::get(&dev.dev_eui).await?.f_cnt_up, 11);
            Err(anyhow!("inert rollback after native state/event creation"))
        },
    ))
    .await;
    assert!(rollback.is_err());
    let restored = device::get(&dev.dev_eui).await?;
    assert_eq!(restored.f_cnt_up, 8);
    assert_eq!(*restored.get_device_session()?, session);
    assert_eq!(
        number("SELECT count(*) AS count FROM durable_uplink_outbox").await,
        0
    );
    assert!(
        integration::mock::get_uplink_event().await.is_none(),
        "native hook must not publish before commit"
    );
    process(&row).await?;
    let committed = device::get(&dev.dev_eui).await?;
    assert_eq!(committed.f_cnt_up, 11);
    let rows=sql_query("SELECT id,kind,application_id,vars,payload,generation FROM durable_uplink_outbox WHERE kind='uplink'").load::<Outbox>(&mut get_async_db_conn().await?).await?;
    assert_eq!(rows.len(), 1);
    let payload = events::UplinkEvent::decode(rows[0].payload.as_slice())?;
    assert_eq!(payload.deduplication_id, id.to_string());
    assert_eq!(payload.f_cnt, 10);
    assert_eq!(payload.data, vec![215, 241, 112, 52]);
    assert_eq!(payload.rx_info.len(), 1);
    assert_eq!(
        payload.rx_info[0].metadata.get("ace_origin_created_ms"),
        Some(&request.created_ms.to_string())
    );
    assert!(dispatch().await?);
    assert!(integration::mock::get_uplink_event().await.is_some());
    assert!(
        process(&row).await.is_err(),
        "completed ownership cannot replay a committed frame"
    );
    assert!(integration::mock::get_uplink_event().await.is_none());
    assert_eq!(device::get(&dev.dev_eui).await?.f_cnt_up, 11);
    config::set((*old_conf).clone());
    sql_query("DELETE FROM durable_uplink_receipt WHERE intake_id=$1")
        .bind::<SqlUuid, _>(id)
        .execute(&mut get_async_db_conn().await?)
        .await?;
    sql_query("DELETE FROM durable_uplink_outbox WHERE intake_id=$1")
        .bind::<SqlUuid, _>(id)
        .execute(&mut get_async_db_conn().await?)
        .await?;
    sql_query("DELETE FROM durable_uplink WHERE id=$1")
        .bind::<SqlUuid, _>(id)
        .execute(&mut get_async_db_conn().await?)
        .await?;
    Ok(())
}
