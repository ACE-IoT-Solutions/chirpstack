//! Inert loopback MQTT peer plus a dedicated synthetic SQL schema. No live
//! broker/device traffic, RF, process fault or retained identity is involved.
use super::mqtt::message_callback;
use crate::uplink::admission_receipt::tests as fixture;
use lrwn::region::CommonName;
use rumqttc::v5::mqttbytes::v5::Packet;
use rumqttc::v5::{AsyncClient, MqttOptions, mqttbytes::QoS};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn packet(socket: &mut tokio::net::TcpStream) -> Packet {
    let fixed = socket.read_u8().await.unwrap();
    let mut bytes = vec![fixed];
    let mut length = 0usize;
    let mut multiplier = 1;
    loop {
        let b = socket.read_u8().await.unwrap();
        bytes.push(b);
        length += usize::from(b & 127) * multiplier;
        assert!(length < 65536);
        if b & 128 == 0 {
            break;
        }
        multiplier *= 128;
        assert!(multiplier <= 128 * 128 * 128);
    }
    let mut payload = vec![0; length];
    socket.read_exact(&mut payload).await.unwrap();
    bytes.extend(payload);
    Packet::read(&mut bytes.as_slice().into(), Some(65536)).unwrap()
}

#[tokio::test]
#[ignore = "requires the explicitly owned PostgreSQL fixture"]
async fn committed_receipt_survives_enqueue_loss_and_binds_own_namespace() -> anyhow::Result<()> {
    let (schema, old) = fixture::setup().await?;
    let event = fixture::packet(fixture::GATEWAY);
    let id = uuid::Uuid::new_v4();
    let deadline = fixture::now().await + 4500;
    let incoming = fixture::publish(&event, id, deadline);
    // Fill an inert client's request channel before admission. A lost receipt
    // enqueue must not roll back custody or cause a later duplicate intake.
    let (full, _unpolled) = AsyncClient::new(MqttOptions::new("unpolled", "127.0.0.1", 1), 1);
    full.try_publish("inert/full", QoS::AtLeastOnce, false, vec![0])?;
    Box::pin(message_callback(
        false,
        "us915_0",
        CommonName::US915,
        incoming.clone(),
        &full,
        "us915_0",
    ))
    .await?;
    assert_eq!(
        fixture::number("SELECT count(*) AS value FROM durable_uplink").await,
        1
    );
    assert_eq!(
        fixture::number("SELECT count(*) AS value FROM durable_uplink_receipt").await,
        1
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (published_tx, published_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert!(matches!(packet(&mut socket).await, Packet::Connect(..)));
        socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
        ready_tx.send(()).unwrap();
        let Packet::Publish(receipt) = packet(&mut socket).await else {
            panic!("Expected admission receipt");
        };
        // Independent connection sees the committed ledger before accepting the
        // application receipt. Local enqueue or an uncommitted row is insufficient.
        assert_eq!(
            fixture::number("SELECT count(*) AS value FROM durable_uplink_receipt").await,
            1
        );
        assert_eq!(
            fixture::number("SELECT count(*) AS value FROM durable_uplink").await,
            1
        );
        socket
            .write_all(&[0x40, 4, (receipt.pkid >> 8) as u8, receipt.pkid as u8, 0, 0])
            .await
            .unwrap();
        published_tx.send(receipt).unwrap();
    });
    let mut options = MqttOptions::new("receipt-peer", address.ip().to_string(), address.port());
    options.set_outgoing_inflight_upper_limit(16);
    let (client, mut eventloop) = AsyncClient::new(options, 8);
    let pump = tokio::spawn(async move { while eventloop.poll().await.is_ok() {} });
    ready_rx.await?;
    let mut bad = incoming.clone();
    bad.properties.as_mut().unwrap().response_topic = Some("application/elsewhere/event/up".into());
    assert!(
        Box::pin(message_callback(
            false,
            "us915_0",
            CommonName::US915,
            bad,
            &client,
            "us915_0"
        ))
        .await
        .is_err()
    );
    Box::pin(message_callback(
        false,
        "us915_0",
        CommonName::US915,
        incoming.clone(),
        &client,
        "us915_0",
    ))
    .await?;
    let receipt = tokio::time::timeout(Duration::from_secs(2), published_rx).await??;
    assert_eq!(
        receipt.topic.as_ref(),
        format!("us915_0/gateway/{}/command/admitted", fixture::GATEWAY).as_bytes()
    );
    assert_eq!(receipt.qos, QoS::AtLeastOnce);
    assert!(!receipt.retain);
    let properties = receipt.properties.as_ref().unwrap();
    assert_eq!(
        properties.correlation_data.as_ref().unwrap().as_ref(),
        id.as_bytes()
    );
    assert_eq!(properties.content_type.as_deref(), Some("application/json"));
    assert_eq!(properties.message_expiry_interval, Some(5));
    let payload: serde_json::Value = serde_json::from_slice(&receipt.payload)?;
    use sha2::Digest;
    assert_eq!(
        payload["payload_sha256"],
        hex::encode(sha2::Sha256::digest(&incoming.payload))
    );
    assert_eq!(payload["delivery_id"], id.to_string());
    assert_eq!(payload["status"], "admitted");
    assert_eq!(payload["event"], "up");
    assert_eq!(
        fixture::number("SELECT count(*) AS value FROM durable_uplink").await,
        1,
        "receipt retry cannot create new processing work"
    );
    peer.await?;
    tokio::time::timeout(Duration::from_secs(2), pump).await??;
    fixture::finish(&schema, old).await
}
