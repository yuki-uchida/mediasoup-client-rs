use mediasoup::prelude::*;
use mediasoup::worker::{WorkerLogLevel, WorkerSettings};
use mediasoup_client_rs::mediasoup_types::data_structures::{DtlsState, ListenInfo, Protocol};
use mediasoup_client_rs::mediasoup_types::rtp_parameters::{
    MediaKind, MimeTypeAudio, MimeTypeVideo, RtcpParameters, RtpCapabilities, RtpCodecCapability,
    RtpCodecParameters, RtpCodecParametersParameters, RtpEncodingParameters,
    RtpHeaderExtensionParameters, RtpHeaderExtensionUri, RtpParameters,
};
use mediasoup_client_rs::webrtc::media_stream::track_remote::{TrackRemote, TrackRemoteEvent};
use mediasoup_client_rs::webrtc::peer_connection::RTCIceTransportPolicy;
use mediasoup_client_rs::{
    ConsumeOptions, Device, Error, RecvTransport, RecvTransportOptions, TransportState,
};
use std::net::{IpAddr, Ipv4Addr};
use std::num::{NonZeroU8, NonZeroU32};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

fn h264_parameters() -> RtpCodecParametersParameters {
    RtpCodecParametersParameters::from([
        ("level-asymmetry-allowed", 1_u32.into()),
        ("packetization-mode", 1_u32.into()),
        ("profile-level-id", "42e01f".into()),
    ])
}

fn router_media_codecs() -> Vec<RtpCodecCapability> {
    vec![
        RtpCodecCapability::Audio {
            mime_type: MimeTypeAudio::Opus,
            preferred_payload_type: None,
            clock_rate: NonZeroU32::new(48_000).unwrap(),
            channels: NonZeroU8::new(2).unwrap(),
            parameters: RtpCodecParametersParameters::default(),
            rtcp_feedback: vec![],
        },
        RtpCodecCapability::Video {
            mime_type: MimeTypeVideo::H264,
            preferred_payload_type: None,
            clock_rate: NonZeroU32::new(90_000).unwrap(),
            parameters: h264_parameters(),
            rtcp_feedback: vec![],
        },
    ]
}

fn audio_producer_parameters(ssrc: u32) -> RtpParameters {
    RtpParameters {
        mid: None,
        codecs: vec![RtpCodecParameters::Audio {
            mime_type: MimeTypeAudio::Opus,
            payload_type: 111,
            clock_rate: NonZeroU32::new(48_000).unwrap(),
            channels: NonZeroU8::new(2).unwrap(),
            parameters: RtpCodecParametersParameters::default(),
            rtcp_feedback: vec![],
        }],
        header_extensions: vec![],
        encodings: vec![RtpEncodingParameters {
            ssrc: Some(ssrc),
            ..Default::default()
        }],
        rtcp: RtcpParameters {
            cname: Some("audio-cname".to_owned()),
            reduced_size: true,
        },
        msid: None,
    }
}

fn video_producer_parameters(ssrc: u32) -> RtpParameters {
    RtpParameters {
        mid: None,
        codecs: vec![RtpCodecParameters::Video {
            mime_type: MimeTypeVideo::H264,
            payload_type: 102,
            clock_rate: NonZeroU32::new(90_000).unwrap(),
            parameters: h264_parameters(),
            rtcp_feedback: vec![],
        }],
        header_extensions: vec![RtpHeaderExtensionParameters {
            uri: RtpHeaderExtensionUri::Mid,
            id: 1,
            encrypt: false,
        }],
        encodings: vec![RtpEncodingParameters {
            ssrc: Some(ssrc),
            ..Default::default()
        }],
        rtcp: RtcpParameters {
            cname: Some("video-cname".to_owned()),
            reduced_size: true,
        },
        msid: None,
    }
}

fn build_rtp_packet(
    payload_type: u8,
    sequence_number: u16,
    timestamp: u32,
    ssrc: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut packet = Vec::with_capacity(12 + payload.len());
    packet.push(0x80);
    packet.push(payload_type & 0x7f);
    packet.extend_from_slice(&sequence_number.to_be_bytes());
    packet.extend_from_slice(&timestamp.to_be_bytes());
    packet.extend_from_slice(&ssrc.to_be_bytes());
    packet.extend_from_slice(payload);
    packet
}

async fn wait_for_state(transport: &RecvTransport, expected: TransportState) {
    timeout(Duration::from_secs(10), async {
        loop {
            if transport.state() == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("transport did not reach expected state");
}

async fn collect_packet(track: Arc<dyn TrackRemote>) -> (u8, u32, Vec<u8>) {
    loop {
        match track.poll().await {
            Some(TrackRemoteEvent::OnRtpPacket(packet)) => {
                return (
                    packet.header.payload_type,
                    packet.header.ssrc,
                    packet.payload.to_vec(),
                );
            }
            Some(_) => continue,
            None => panic!("track ended before receiving a packet"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn consumes_audio_and_video_rtp_from_mediasoup() {
    // Arrange: start a mediasoup worker and router with Opus and H.264.
    let worker_manager = WorkerManager::new();
    let mut worker_settings = WorkerSettings::default();
    worker_settings.log_level = WorkerLogLevel::Error;
    worker_settings.log_tags.clear();
    let worker = worker_manager
        .create_worker(worker_settings)
        .await
        .expect("failed to create worker");
    let router = worker
        .create_router(RouterOptions::new(router_media_codecs()))
        .await
        .expect("failed to create router");
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

    // Arrange: create DirectTransport producers that inject Opus and H.264 RTP.
    let direct_transport = router
        .create_direct_transport(DirectTransportOptions::default())
        .await
        .expect("failed to create direct transport");
    let audio_ssrc = 0x1111_1111;
    let video_ssrc = 0x2222_2222;
    let audio_producer = direct_transport
        .produce(ProducerOptions::new(
            MediaKind::Audio,
            audio_producer_parameters(audio_ssrc),
        ))
        .await
        .expect("failed to create audio producer");
    let video_producer = direct_transport
        .produce(ProducerOptions::new(
            MediaKind::Video,
            video_producer_parameters(video_ssrc),
        ))
        .await
        .expect("failed to create video producer");

    // Arrange: create a mediasoup WebRtcTransport that sends to our client.
    let server_transport = router
        .create_webrtc_transport(WebRtcTransportOptions::new(
            WebRtcTransportListenInfos::new(ListenInfo {
                protocol: Protocol::Udp,
                ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                announced_address: None,
                expose_internal_ip: false,
                port: None,
                port_range: None,
                flags: None,
                send_buffer_size: None,
                recv_buffer_size: None,
            }),
        ))
        .await
        .expect("failed to create WebRtcTransport");

    // Arrange: load the client Device and create the receive transport.
    let mut device = Device::new();
    device
        .load(router_rtp_capabilities)
        .await
        .expect("failed to load device");
    let client_rtp_capabilities = device
        .rtp_capabilities()
        .expect("device should be loaded")
        .clone();
    assert!(device.can_produce(MediaKind::Audio).unwrap());
    assert!(device.can_produce(MediaKind::Video).unwrap());

    let client_transport = device
        .create_recv_transport(RecvTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create recv transport");
    assert_eq!(client_transport.state(), TransportState::New);

    let signaling_transport = server_transport.clone();
    client_transport.on_connect(move |dtls_parameters| {
        let signaling_transport = signaling_transport.clone();
        async move {
            signaling_transport
                .connect(WebRtcTransportRemoteParameters { dtls_parameters })
                .await
                .map_err(|error| Error::ConnectHandler(error.to_string()))
        }
    });

    // Arrange: create server-side Consumers for both producers.
    let audio_server_consumer = server_transport
        .consume(ConsumerOptions::new(
            audio_producer.id(),
            client_rtp_capabilities.clone(),
        ))
        .await
        .expect("failed to create server audio consumer");
    let video_server_consumer = server_transport
        .consume(ConsumerOptions::new(
            video_producer.id(),
            client_rtp_capabilities,
        ))
        .await
        .expect("failed to create server video consumer");

    // Act: consume both tracks on the client transport.
    let audio_consumer = client_transport
        .consume(ConsumeOptions {
            id: audio_server_consumer.id().to_string(),
            producer_id: audio_server_consumer.producer_id().to_string(),
            kind: audio_server_consumer.kind(),
            rtp_parameters: audio_server_consumer.rtp_parameters().clone(),
            stream_id: None,
        })
        .await
        .expect("failed to consume audio");
    let video_consumer = client_transport
        .consume(ConsumeOptions {
            id: video_server_consumer.id().to_string(),
            producer_id: video_server_consumer.producer_id().to_string(),
            kind: video_server_consumer.kind(),
            rtp_parameters: video_server_consumer.rtp_parameters().clone(),
            stream_id: None,
        })
        .await
        .expect("failed to consume video");

    assert_eq!(audio_consumer.kind(), MediaKind::Audio);
    assert_eq!(video_consumer.kind(), MediaKind::Video);

    // Wait until ICE and DTLS are connected before injecting RTP.
    wait_for_state(&client_transport, TransportState::Connected).await;

    let audio_consumer_for_task = audio_consumer.clone();
    let audio_task = tokio::spawn(async move {
        let track = audio_consumer_for_task
            .track()
            .await
            .expect("audio track did not arrive");
        let track_id = track.track_id().await;
        let packet = collect_packet(track).await;
        (track_id, packet)
    });
    let video_consumer_for_task = video_consumer.clone();
    let video_task = tokio::spawn(async move {
        let track = video_consumer_for_task
            .track()
            .await
            .expect("video track did not arrive");
        let track_id = track.track_id().await;
        let packet = collect_packet(track).await;
        (track_id, packet)
    });

    let (Producer::Direct(audio_direct), Producer::Direct(video_direct)) =
        (&audio_producer, &video_producer)
    else {
        panic!("expected direct producers");
    };

    let audio_payload = b"opus-payload";
    let video_payload = b"\x67h264-payload";
    for index in 0..20_u16 {
        audio_direct
            .send(build_rtp_packet(
                111,
                index,
                u32::from(index) * 960,
                audio_ssrc,
                audio_payload,
            ))
            .expect("failed to send audio RTP");
        video_direct
            .send(build_rtp_packet(
                102,
                index,
                u32::from(index) * 3000,
                video_ssrc,
                video_payload,
            ))
            .expect("failed to send video RTP");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let (audio_track_id, (audio_payload_type, audio_received_ssrc, audio_received_payload)) =
        timeout(Duration::from_secs(10), audio_task)
            .await
            .expect("audio packet timeout")
            .expect("audio task panicked");
    let (video_track_id, (video_payload_type, video_received_ssrc, video_received_payload)) =
        timeout(Duration::from_secs(10), video_task)
            .await
            .expect("video packet timeout")
            .expect("video task panicked");

    assert_eq!(audio_track_id, audio_consumer.id());
    assert_eq!(video_track_id, video_consumer.id());

    // Assert: received RTP matches the Consumer's RTP parameters.
    let audio_parameters = audio_consumer.rtp_parameters();
    let expected_audio_ssrc = audio_parameters.encodings[0].ssrc.unwrap();
    let expected_audio_payload_type = audio_parameters.codecs[0].payload_type();
    assert_eq!(audio_received_ssrc, expected_audio_ssrc);
    assert_eq!(audio_payload_type, expected_audio_payload_type);
    assert_eq!(audio_received_payload, audio_payload);

    let video_parameters = video_consumer.rtp_parameters();
    let expected_video_ssrc = video_parameters.encodings[0].ssrc.unwrap();
    let expected_video_payload_type = video_parameters.codecs[0].payload_type();
    assert_eq!(video_received_ssrc, expected_video_ssrc);
    assert_eq!(video_payload_type, expected_video_payload_type);
    assert_eq!(video_received_payload, video_payload);

    // Assert: pause, resume, and close renegotiate the receive transport.
    audio_consumer
        .pause()
        .await
        .expect("failed to pause consumer");
    assert!(audio_consumer.paused());
    audio_consumer
        .resume()
        .await
        .expect("failed to resume consumer");
    assert!(!audio_consumer.paused());
    audio_consumer
        .close()
        .await
        .expect("failed to close consumer");
    assert!(audio_consumer.closed());

    client_transport
        .close()
        .await
        .expect("failed to close transport");
    assert_eq!(client_transport.state(), TransportState::Closed);
    assert!(video_consumer.closed());
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_recv_transport_without_close_closes_server_transport() {
    // Arrange: start a router and a mediasoup WebRtcTransport.
    let worker_manager = WorkerManager::new();
    let mut worker_settings = WorkerSettings::default();
    worker_settings.log_level = WorkerLogLevel::Error;
    worker_settings.log_tags.clear();
    let worker = worker_manager
        .create_worker(worker_settings)
        .await
        .expect("failed to create worker");
    let router = worker
        .create_router(RouterOptions::new(router_media_codecs()))
        .await
        .expect("failed to create router");
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");
    let server_transport = router
        .create_webrtc_transport(WebRtcTransportOptions::new(
            WebRtcTransportListenInfos::new(ListenInfo {
                protocol: Protocol::Udp,
                ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                announced_address: None,
                expose_internal_ip: false,
                port: None,
                port_range: None,
                flags: None,
                send_buffer_size: None,
                recv_buffer_size: None,
            }),
        ))
        .await
        .expect("failed to create WebRtcTransport");

    let direct_transport = router
        .create_direct_transport(DirectTransportOptions::default())
        .await
        .expect("failed to create direct transport");
    let producer = direct_transport
        .produce(ProducerOptions::new(
            MediaKind::Audio,
            audio_producer_parameters(0x1111_1111),
        ))
        .await
        .expect("failed to create audio producer");

    let mut device = Device::new();
    device
        .load(router_rtp_capabilities)
        .await
        .expect("failed to load device");
    let client_rtp_capabilities = device
        .rtp_capabilities()
        .expect("device should be loaded")
        .clone();
    let client_transport = device
        .create_recv_transport(RecvTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create recv transport");
    let signaling_transport = server_transport.clone();
    client_transport.on_connect(move |dtls_parameters| {
        let signaling_transport = signaling_transport.clone();
        async move {
            signaling_transport
                .connect(WebRtcTransportRemoteParameters { dtls_parameters })
                .await
                .map_err(|error| Error::ConnectHandler(error.to_string()))
        }
    });
    let server_consumer = server_transport
        .consume(ConsumerOptions::new(producer.id(), client_rtp_capabilities))
        .await
        .expect("failed to create server consumer");

    // Act: establish ICE and DTLS, then drop the transport without calling close().
    let consumer = client_transport
        .consume(ConsumeOptions {
            id: server_consumer.id().to_string(),
            producer_id: server_consumer.producer_id().to_string(),
            kind: server_consumer.kind(),
            rtp_parameters: server_consumer.rtp_parameters().clone(),
            stream_id: None,
        })
        .await
        .expect("failed to consume audio");
    wait_for_state(&client_transport, TransportState::Connected).await;
    assert_eq!(server_transport.dtls_state(), DtlsState::Connected);

    drop(client_transport);

    // Assert: the Consumer is marked closed synchronously while it is still alive.
    assert!(consumer.closed());

    // Assert: the server observes DTLS closing even while the Consumer is still alive.
    timeout(Duration::from_secs(5), async {
        loop {
            if server_transport.dtls_state() == DtlsState::Closed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("server DTLS did not close after dropping the transport");
    drop(consumer);
}

#[tokio::test(flavor = "multi_thread")]
async fn closes_video_consumer_and_consumes_video_again() {
    // Arrange: start a mediasoup worker and router with Opus and H.264.
    let worker_manager = WorkerManager::new();
    let mut worker_settings = WorkerSettings::default();
    worker_settings.log_level = WorkerLogLevel::Error;
    worker_settings.log_tags.clear();
    let worker = worker_manager
        .create_worker(worker_settings)
        .await
        .expect("failed to create worker");
    let router = worker
        .create_router(RouterOptions::new(router_media_codecs()))
        .await
        .expect("failed to create router");
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

    // Arrange: create DirectTransport producers that inject Opus and H.264 RTP.
    let direct_transport = router
        .create_direct_transport(DirectTransportOptions::default())
        .await
        .expect("failed to create direct transport");
    let audio_producer = direct_transport
        .produce(ProducerOptions::new(
            MediaKind::Audio,
            audio_producer_parameters(0x1111_1111),
        ))
        .await
        .expect("failed to create audio producer");
    let video_producer = direct_transport
        .produce(ProducerOptions::new(
            MediaKind::Video,
            video_producer_parameters(0x2222_2222),
        ))
        .await
        .expect("failed to create video producer");

    // Arrange: create a mediasoup WebRtcTransport that sends to our client.
    let server_transport = router
        .create_webrtc_transport(WebRtcTransportOptions::new(
            WebRtcTransportListenInfos::new(ListenInfo {
                protocol: Protocol::Udp,
                ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                announced_address: None,
                expose_internal_ip: false,
                port: None,
                port_range: None,
                flags: None,
                send_buffer_size: None,
                recv_buffer_size: None,
            }),
        ))
        .await
        .expect("failed to create WebRtcTransport");

    // Arrange: load the client Device and create the receive transport.
    let mut device = Device::new();
    device
        .load(router_rtp_capabilities)
        .await
        .expect("failed to load device");
    let client_rtp_capabilities = device
        .rtp_capabilities()
        .expect("device should be loaded")
        .clone();
    let client_transport = device
        .create_recv_transport(RecvTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create recv transport");

    let signaling_transport = server_transport.clone();
    client_transport.on_connect(move |dtls_parameters| {
        let signaling_transport = signaling_transport.clone();
        async move {
            signaling_transport
                .connect(WebRtcTransportRemoteParameters { dtls_parameters })
                .await
                .map_err(|error| Error::ConnectHandler(error.to_string()))
        }
    });

    // Arrange: consume audio and video on the client transport.
    let audio_server_consumer = server_transport
        .consume(ConsumerOptions::new(
            audio_producer.id(),
            client_rtp_capabilities.clone(),
        ))
        .await
        .expect("failed to create server audio consumer");
    let video_server_consumer = server_transport
        .consume(ConsumerOptions::new(
            video_producer.id(),
            client_rtp_capabilities.clone(),
        ))
        .await
        .expect("failed to create server video consumer");
    let _audio_consumer = client_transport
        .consume(ConsumeOptions {
            id: audio_server_consumer.id().to_string(),
            producer_id: audio_server_consumer.producer_id().to_string(),
            kind: audio_server_consumer.kind(),
            rtp_parameters: audio_server_consumer.rtp_parameters().clone(),
            stream_id: None,
        })
        .await
        .expect("failed to consume audio");
    let video_consumer = client_transport
        .consume(ConsumeOptions {
            id: video_server_consumer.id().to_string(),
            producer_id: video_server_consumer.producer_id().to_string(),
            kind: video_server_consumer.kind(),
            rtp_parameters: video_server_consumer.rtp_parameters().clone(),
            stream_id: None,
        })
        .await
        .expect("failed to consume video");
    wait_for_state(&client_transport, TransportState::Connected).await;

    // Act: close the video Consumer, then consume another video Producer.
    video_consumer
        .close()
        .await
        .expect("failed to close video consumer");
    assert!(video_consumer.closed());

    let second_video_ssrc = 0x3333_3333;
    let second_video_producer = direct_transport
        .produce(ProducerOptions::new(
            MediaKind::Video,
            video_producer_parameters(second_video_ssrc),
        ))
        .await
        .expect("failed to create second video producer");
    let second_server_consumer = server_transport
        .consume(ConsumerOptions::new(
            second_video_producer.id(),
            client_rtp_capabilities,
        ))
        .await
        .expect("failed to create second server video consumer");
    let second_video_consumer = client_transport
        .consume(ConsumeOptions {
            id: second_server_consumer.id().to_string(),
            producer_id: second_server_consumer.producer_id().to_string(),
            kind: second_server_consumer.kind(),
            rtp_parameters: second_server_consumer.rtp_parameters().clone(),
            stream_id: None,
        })
        .await
        .expect("failed to consume video after closing video consumer");

    // Arrange: collect the first RTP packet of the second video Consumer.
    let second_consumer_for_task = second_video_consumer.clone();
    let second_task = tokio::spawn(async move {
        let track = second_consumer_for_task
            .track()
            .await
            .expect("second video track did not arrive");
        collect_packet(track).await
    });
    let Producer::Direct(second_direct) = &second_video_producer else {
        panic!("expected direct producer");
    };
    let payload = b"\x67second-video-payload";
    for index in 0..20_u16 {
        second_direct
            .send(build_rtp_packet(
                102,
                index,
                u32::from(index) * 3000,
                second_video_ssrc,
                payload,
            ))
            .expect("failed to send second video RTP");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Assert: the second video Consumer receives RTP matching its parameters.
    let (payload_type, ssrc, received_payload) = timeout(Duration::from_secs(10), second_task)
        .await
        .expect("second video packet timeout")
        .expect("second video task panicked");
    let second_parameters = second_video_consumer.rtp_parameters();
    assert_eq!(ssrc, second_parameters.encodings[0].ssrc.unwrap());
    assert_eq!(payload_type, second_parameters.codecs[0].payload_type());
    assert_eq!(received_payload, payload);

    client_transport
        .close()
        .await
        .expect("failed to close transport");
}
