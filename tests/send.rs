use mediasoup::prelude::*;
use mediasoup::worker::{WorkerLogLevel, WorkerSettings};
use mediasoup_client_rs::mediasoup_types::data_structures::{DtlsState, ListenInfo, Protocol};
use mediasoup_client_rs::mediasoup_types::rtp_parameters::{
    MediaKind, MimeType, MimeTypeAudio, MimeTypeVideo, RtpCapabilities, RtpCodecCapability,
    RtpCodecParametersParameters, RtpEncodingParameters,
};
use mediasoup_client_rs::webrtc::media_stream::MediaStreamTrack;
use mediasoup_client_rs::webrtc::media_stream::track_local::TrackLocal;
use mediasoup_client_rs::webrtc::media_stream::track_local::static_rtp::TrackLocalStaticRTP;
use mediasoup_client_rs::webrtc::peer_connection::RTCIceTransportPolicy;
use mediasoup_client_rs::{
    Device, Error, ProduceOptions, SendTransport, SendTransportOptions, TransportState,
};
use rtc::rtp::header::Header;
use rtc::rtp::packet::Packet;
use rtc::rtp_transceiver::rtp_sender::RtpCodecKind;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::num::{NonZeroU8, NonZeroU32};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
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
            rtcp_feedback: vec![RtcpFeedback::NackPli],
        },
    ]
}

async fn create_router() -> Router {
    create_router_with_codecs(router_media_codecs()).await
}

async fn create_router_with_codecs(media_codecs: Vec<RtpCodecCapability>) -> Router {
    let worker_manager = WorkerManager::new();
    let mut worker_settings = WorkerSettings::default();
    worker_settings.log_level = WorkerLogLevel::Error;
    worker_settings.log_tags.clear();
    let worker = worker_manager
        .create_worker(worker_settings)
        .await
        .expect("failed to create worker");
    worker
        .create_router(RouterOptions::new(media_codecs))
        .await
        .expect("failed to create router")
}

async fn create_server_transport(router: &Router) -> WebRtcTransport {
    router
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
        .expect("failed to create WebRtcTransport")
}

fn audio_track() -> Arc<TrackLocalStaticRTP> {
    Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
        "stream-audio".to_owned(),
        "track-audio".to_owned(),
        "audio".to_owned(),
        RtpCodecKind::Audio,
        vec![],
    )))
}

fn video_track() -> Arc<TrackLocalStaticRTP> {
    Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
        "stream-video".to_owned(),
        "track-video".to_owned(),
        "video".to_owned(),
        RtpCodecKind::Video,
        vec![],
    )))
}

fn rtp_packet(
    payload_type: u8,
    sequence_number: u16,
    timestamp: u32,
    ssrc: u32,
    payload: &[u8],
) -> Packet {
    Packet {
        header: Header {
            version: 2,
            payload_type,
            sequence_number,
            timestamp,
            ssrc,
            ..Default::default()
        },
        payload: payload.to_vec().into(),
    }
}

async fn wait_for_state(transport: &SendTransport, expected: TransportState) {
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

fn assert_contains_payload(packet: &[u8], payload: &[u8]) {
    assert!(
        packet
            .windows(payload.len())
            .any(|window| window == payload),
        "received RTP packet did not contain the sent payload"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn produces_audio_and_video_rtp_to_mediasoup() {
    // Arrange: start a router and a WebRtcTransport for the sending client.
    let router = create_router().await;
    let server_transport = create_server_transport(&router).await;
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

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
        .create_send_transport(SendTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create send transport");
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

    let server_producers: Arc<Mutex<HashMap<String, Producer>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let signaling_transport = server_transport.clone();
    let signaling_producers = Arc::clone(&server_producers);
    client_transport.on_produce(move |kind, rtp_parameters| {
        let signaling_transport = signaling_transport.clone();
        let signaling_producers = Arc::clone(&signaling_producers);
        async move {
            let producer = signaling_transport
                .produce(ProducerOptions::new(kind, rtp_parameters))
                .await
                .map_err(|error| Error::ProduceHandler(error.to_string()))?;
            let id = producer.id().to_string();
            signaling_producers
                .lock()
                .expect("server producers lock")
                .insert(id.clone(), producer);
            Ok(id)
        }
    });

    // Act: produce Opus and H.264 tracks.
    let audio_track = audio_track();
    let video_track = video_track();
    let audio_producer = client_transport
        .produce(ProduceOptions::new(audio_track.clone()))
        .await
        .expect("failed to produce audio");
    let video_producer = client_transport
        .produce(ProduceOptions::new(video_track.clone()))
        .await
        .expect("failed to produce video");

    assert_eq!(audio_producer.kind(), MediaKind::Audio);
    assert_eq!(video_producer.kind(), MediaKind::Video);
    assert!(!audio_producer.id().is_empty());
    assert!(!video_producer.id().is_empty());

    wait_for_state(&client_transport, TransportState::Connected).await;

    let audio_server_producer = server_producers
        .lock()
        .expect("server producers lock")
        .get(audio_producer.id())
        .cloned()
        .expect("audio producer should exist on server");
    let video_server_producer = server_producers
        .lock()
        .expect("server producers lock")
        .get(video_producer.id())
        .cloned()
        .expect("video producer should exist on server");

    assert_eq!(
        audio_server_producer.rtp_parameters().encodings[0].ssrc,
        audio_producer.rtp_parameters().encodings[0].ssrc
    );
    assert_eq!(
        video_server_producer.rtp_parameters().encodings[0].ssrc,
        video_producer.rtp_parameters().encodings[0].ssrc
    );

    // Arrange: consume both Producers on a DirectTransport to observe RTP at the server.
    let direct_transport = router
        .create_direct_transport(DirectTransportOptions::default())
        .await
        .expect("failed to create direct transport");
    let audio_server_consumer = direct_transport
        .consume(ConsumerOptions::new(
            audio_server_producer.id(),
            client_rtp_capabilities.clone(),
        ))
        .await
        .expect("failed to create server audio consumer");
    let video_server_consumer = direct_transport
        .consume(ConsumerOptions::new(
            video_server_producer.id(),
            client_rtp_capabilities,
        ))
        .await
        .expect("failed to create server video consumer");

    let (audio_tx, mut audio_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let (video_tx, mut video_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let _audio_handler = audio_server_consumer.on_rtp(move |packet| {
        let _ = audio_tx.send(packet.to_vec());
    });
    let _video_handler = video_server_consumer.on_rtp(move |packet| {
        let _ = video_tx.send(packet.to_vec());
    });

    let audio_parameters = audio_producer.rtp_parameters();
    let audio_ssrc = audio_parameters.encodings[0].ssrc.expect("audio ssrc");
    let audio_payload_type = audio_parameters.codecs[0].payload_type();
    let video_parameters = video_producer.rtp_parameters();
    let video_ssrc = video_parameters.encodings[0].ssrc.unwrap();
    let video_payload_type = video_parameters.codecs[0].payload_type();

    let audio_payload = b"opus-payload";
    let video_payload = b"\x67h264-sps-payload";
    for index in 0..20_u16 {
        audio_track
            .write_rtp(rtp_packet(
                audio_payload_type,
                index,
                u32::from(index) * 960,
                audio_ssrc,
                audio_payload,
            ))
            .await
            .expect("failed to write audio RTP");
        video_track
            .write_rtp(rtp_packet(
                video_payload_type,
                index,
                u32::from(index) * 3000,
                video_ssrc,
                video_payload,
            ))
            .await
            .expect("failed to write video RTP");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let audio_received = timeout(Duration::from_secs(10), audio_rx.recv())
        .await
        .expect("audio packet timeout")
        .expect("audio packet channel closed");
    let video_received = timeout(Duration::from_secs(10), video_rx.recv())
        .await
        .expect("video packet timeout")
        .expect("video packet channel closed");
    assert_contains_payload(&audio_received, audio_payload);
    assert_contains_payload(&video_received, video_payload);

    // Assert: Producer pause, resume, and close renegotiate the sending transport.
    audio_producer
        .pause()
        .await
        .expect("failed to pause producer");
    assert!(audio_producer.paused());
    audio_producer
        .resume()
        .await
        .expect("failed to resume producer");
    assert!(!audio_producer.paused());
    audio_producer
        .close()
        .await
        .expect("failed to close producer");
    assert!(audio_producer.closed());

    client_transport
        .close()
        .await
        .expect("failed to close transport");
    assert_eq!(client_transport.state(), TransportState::Closed);
    assert!(video_producer.closed());
}

#[tokio::test(flavor = "multi_thread")]
async fn produces_two_simulcast_layers_with_rids() {
    // Arrange: start a router and a WebRtcTransport for the sending client.
    let router = create_router().await;
    let server_transport = create_server_transport(&router).await;
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

    let mut device = Device::new();
    device
        .load(router_rtp_capabilities)
        .await
        .expect("failed to load device");
    let client_transport = device
        .create_send_transport(SendTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create send transport");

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

    let server_producers: Arc<Mutex<HashMap<String, Producer>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let signaling_transport = server_transport.clone();
    let signaling_producers = Arc::clone(&server_producers);
    client_transport.on_produce(move |kind, rtp_parameters| {
        let signaling_transport = signaling_transport.clone();
        let signaling_producers = Arc::clone(&signaling_producers);
        async move {
            let producer = signaling_transport
                .produce(ProducerOptions::new(kind, rtp_parameters))
                .await
                .map_err(|error| Error::ProduceHandler(error.to_string()))?;
            let id = producer.id().to_string();
            signaling_producers
                .lock()
                .expect("server producers lock")
                .insert(id.clone(), producer);
            Ok(id)
        }
    });

    // Act: produce a video track with two RID encodings.
    let video_track = video_track();
    let video_producer = client_transport
        .produce(ProduceOptions {
            track: video_track.clone(),
            encodings: vec![
                RtpEncodingParameters {
                    rid: Some("r0".to_owned()),
                    ..Default::default()
                },
                RtpEncodingParameters {
                    rid: Some("r1".to_owned()),
                    ..Default::default()
                },
            ],
            codec: None,
        })
        .await
        .expect("failed to produce simulcast video");

    let client_encodings = &video_producer.rtp_parameters().encodings;
    assert_eq!(client_encodings.len(), 2);
    assert_eq!(client_encodings[0].rid.as_deref(), Some("r0"));
    assert_eq!(client_encodings[1].rid.as_deref(), Some("r1"));
    let ssrc_r0 = client_encodings[0].ssrc.expect("r0 ssrc");
    let ssrc_r1 = client_encodings[1].ssrc.expect("r1 ssrc");
    assert_ne!(ssrc_r0, ssrc_r1);

    wait_for_state(&client_transport, TransportState::Connected).await;

    let server_producer = server_producers
        .lock()
        .expect("server producers lock")
        .get(video_producer.id())
        .cloned()
        .expect("simulcast producer should exist on server");
    let server_encodings = &server_producer.rtp_parameters().encodings;
    assert_eq!(server_encodings.len(), 2);
    assert_eq!(server_encodings[0].rid.as_deref(), Some("r0"));
    assert_eq!(server_encodings[1].rid.as_deref(), Some("r1"));

    let payload_type = video_producer.rtp_parameters().codecs[0].payload_type();
    let payload = b"\x67simulcast-sps-payload";
    for ssrc in [ssrc_r0, ssrc_r1] {
        for index in 0..20_u16 {
            video_track
                .write_rtp(rtp_packet(
                    payload_type,
                    index,
                    u32::from(index) * 3000,
                    ssrc,
                    payload,
                ))
                .await
                .expect("failed to write simulcast RTP");
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Assert: both RID streams reach the server Producer.
    let stats = timeout(Duration::from_secs(10), async {
        loop {
            let stats = server_producer
                .get_stats()
                .await
                .expect("failed to get server producer stats");
            let has_r0 = stats.iter().any(|stat| {
                stat.rid.as_deref() == Some("r0") && stat.ssrc == ssrc_r0 && stat.packet_count >= 20
            });
            let has_r1 = stats.iter().any(|stat| {
                stat.rid.as_deref() == Some("r1") && stat.ssrc == ssrc_r1 && stat.packet_count >= 20
            });
            if has_r0 && has_r1 {
                break stats;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("simulcast RTP did not reach both layers");
    assert_eq!(stats.len(), 2);

    client_transport
        .close()
        .await
        .expect("failed to close transport");
}

#[tokio::test(flavor = "multi_thread")]
async fn notifies_producer_of_keyframe_requests() {
    // Arrange: start a router, a server WebRtcTransport and a sending client transport.
    let router = create_router().await;
    let server_transport = create_server_transport(&router).await;
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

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
        .create_send_transport(SendTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create send transport");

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

    let server_producers: Arc<Mutex<HashMap<String, Producer>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let signaling_transport = server_transport.clone();
    let signaling_producers = Arc::clone(&server_producers);
    client_transport.on_produce(move |kind, rtp_parameters| {
        let signaling_transport = signaling_transport.clone();
        let signaling_producers = Arc::clone(&signaling_producers);
        async move {
            let producer = signaling_transport
                .produce(ProducerOptions::new(kind, rtp_parameters))
                .await
                .map_err(|error| Error::ProduceHandler(error.to_string()))?;
            let id = producer.id().to_string();
            signaling_producers
                .lock()
                .expect("server producers lock")
                .insert(id.clone(), producer);
            Ok(id)
        }
    });

    let video_track = video_track();
    let video_producer = client_transport
        .produce(ProduceOptions::new(video_track.clone()))
        .await
        .expect("failed to produce video");
    wait_for_state(&client_transport, TransportState::Connected).await;
    let server_producer = server_producers
        .lock()
        .expect("server producers lock")
        .get(video_producer.id())
        .cloned()
        .expect("video producer should exist on server");

    // Arrange: send RTP so the server Producer creates its RTP stream.
    let payload_type = video_producer.rtp_parameters().codecs[0].payload_type();
    let ssrc = video_producer.rtp_parameters().encodings[0]
        .ssrc
        .expect("video ssrc");
    video_track
        .write_rtp(rtp_packet(
            payload_type,
            0,
            0,
            ssrc,
            b"\x67keyframe-payload",
        ))
        .await
        .expect("failed to write video RTP");
    timeout(Duration::from_secs(10), async {
        loop {
            let stats = server_producer
                .get_stats()
                .await
                .expect("failed to get server producer stats");
            if stats.iter().any(|stat| stat.packet_count >= 1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("video RTP did not reach the server Producer");

    // Arrange: wait for the Producer to observe a key frame request.
    let producer_for_wait = video_producer.clone();
    let keyframe_wait = tokio::spawn(async move { producer_for_wait.keyframe_requested().await });

    // Act: create a server Consumer and request a key frame from the server.
    let direct_transport = router
        .create_direct_transport(DirectTransportOptions::default())
        .await
        .expect("failed to create direct transport");
    let consumer = direct_transport
        .consume(ConsumerOptions::new(
            server_producer.id(),
            client_rtp_capabilities,
        ))
        .await
        .expect("failed to create server consumer");
    consumer
        .request_key_frame()
        .await
        .expect("failed to request key frame");

    // Assert: the Producer is notified of the key frame request.
    timeout(Duration::from_secs(10), keyframe_wait)
        .await
        .expect("keyframe request timeout")
        .expect("keyframe wait task panicked")
        .expect("keyframe_requested failed");

    client_transport
        .close()
        .await
        .expect("failed to close transport");
}

#[tokio::test(flavor = "multi_thread")]
async fn switches_simulcast_consumer_to_preferred_spatial_layer() {
    // Arrange: start a router, a server WebRtcTransport and a sending client transport.
    let router = create_router().await;
    let server_transport = create_server_transport(&router).await;
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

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
        .create_send_transport(SendTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create send transport");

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

    let server_producers: Arc<Mutex<HashMap<String, Producer>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let signaling_transport = server_transport.clone();
    let signaling_producers = Arc::clone(&server_producers);
    client_transport.on_produce(move |kind, rtp_parameters| {
        let signaling_transport = signaling_transport.clone();
        let signaling_producers = Arc::clone(&signaling_producers);
        async move {
            let producer = signaling_transport
                .produce(ProducerOptions::new(kind, rtp_parameters))
                .await
                .map_err(|error| Error::ProduceHandler(error.to_string()))?;
            let id = producer.id().to_string();
            signaling_producers
                .lock()
                .expect("server producers lock")
                .insert(id.clone(), producer);
            Ok(id)
        }
    });

    let video_track = video_track();
    let video_producer = client_transport
        .produce(ProduceOptions {
            track: video_track.clone(),
            encodings: vec![
                RtpEncodingParameters {
                    rid: Some("r0".to_owned()),
                    ..Default::default()
                },
                RtpEncodingParameters {
                    rid: Some("r1".to_owned()),
                    ..Default::default()
                },
            ],
            codec: None,
        })
        .await
        .expect("failed to produce simulcast video");
    wait_for_state(&client_transport, TransportState::Connected).await;
    let server_producer = server_producers
        .lock()
        .expect("server producers lock")
        .get(video_producer.id())
        .cloned()
        .expect("simulcast producer should exist on server");

    // Arrange: consume the simulcast Producer starting at spatial layer 0.
    let direct_transport = router
        .create_direct_transport(DirectTransportOptions::default())
        .await
        .expect("failed to create direct transport");
    let mut consumer_options = ConsumerOptions::new(server_producer.id(), client_rtp_capabilities);
    consumer_options.preferred_layers = Some(ConsumerLayers {
        spatial_layer: 0,
        temporal_layer: None,
    });
    let consumer = direct_transport
        .consume(consumer_options)
        .await
        .expect("failed to create server consumer");

    let payload_type = video_producer.rtp_parameters().codecs[0].payload_type();
    let encodings = video_producer.rtp_parameters().encodings.clone();
    let ssrc_r0 = encodings[0].ssrc.expect("r0 ssrc");
    let ssrc_r1 = encodings[1].ssrc.expect("r1 ssrc");
    let payload = b"\x67simulcast-sps-payload";
    let stop = Arc::new(AtomicBool::new(false));
    let send_task = {
        let video_track = video_track.clone();
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut index = 0_u16;
            while !stop.load(Ordering::SeqCst) {
                for ssrc in [ssrc_r0, ssrc_r1] {
                    video_track
                        .write_rtp(rtp_packet(
                            payload_type,
                            index,
                            u32::from(index) * 3000,
                            ssrc,
                            payload,
                        ))
                        .await
                        .expect("failed to write simulcast RTP");
                }
                index = index.wrapping_add(1);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };

    // Assert: the Consumer starts at spatial layer 0.
    timeout(Duration::from_secs(10), async {
        loop {
            if consumer
                .current_layers()
                .is_some_and(|layers| layers.spatial_layer == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("consumer did not start at spatial layer 0");

    // Act: request the high spatial layer.
    consumer
        .set_preferred_layers(ConsumerLayers {
            spatial_layer: 1,
            temporal_layer: None,
        })
        .await
        .expect("failed to set preferred layers");

    // Assert: the Consumer switches to spatial layer 1.
    let switched = timeout(Duration::from_secs(10), async {
        loop {
            if consumer
                .current_layers()
                .is_some_and(|layers| layers.spatial_layer == 1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    stop.store(true, Ordering::SeqCst);
    let _ = send_task.await;
    switched.expect("consumer did not switch to spatial layer 1");

    client_transport
        .close()
        .await
        .expect("failed to close transport");
}

#[tokio::test(flavor = "multi_thread")]
async fn produces_with_the_requested_codec() {
    // Arrange: start a router that offers VP8 before H.264.
    let vp8 = RtpCodecCapability::Video {
        mime_type: MimeTypeVideo::Vp8,
        preferred_payload_type: None,
        clock_rate: NonZeroU32::new(90_000).unwrap(),
        parameters: RtpCodecParametersParameters::default(),
        rtcp_feedback: vec![],
    };
    let h264 = RtpCodecCapability::Video {
        mime_type: MimeTypeVideo::H264,
        preferred_payload_type: None,
        clock_rate: NonZeroU32::new(90_000).unwrap(),
        parameters: h264_parameters(),
        rtcp_feedback: vec![],
    };
    let router = create_router_with_codecs(vec![vp8, h264.clone()]).await;
    let server_transport = create_server_transport(&router).await;
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

    let mut device = Device::new();
    device
        .load(router_rtp_capabilities)
        .await
        .expect("failed to load device");
    let client_transport = device
        .create_send_transport(SendTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create send transport");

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

    let server_producers: Arc<Mutex<HashMap<String, Producer>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let signaling_transport = server_transport.clone();
    let signaling_producers = Arc::clone(&server_producers);
    client_transport.on_produce(move |kind, rtp_parameters| {
        let signaling_transport = signaling_transport.clone();
        let signaling_producers = Arc::clone(&signaling_producers);
        async move {
            let producer = signaling_transport
                .produce(ProducerOptions::new(kind, rtp_parameters))
                .await
                .map_err(|error| Error::ProduceHandler(error.to_string()))?;
            let id = producer.id().to_string();
            signaling_producers
                .lock()
                .expect("server producers lock")
                .insert(id.clone(), producer);
            Ok(id)
        }
    });

    // Act: produce video with H.264 selected.
    let video_producer = client_transport
        .produce(ProduceOptions {
            track: video_track(),
            encodings: Vec::new(),
            codec: Some(h264),
        })
        .await
        .expect("failed to produce H.264 video");
    let server_producer = server_producers
        .lock()
        .expect("server producers lock")
        .get(video_producer.id())
        .cloned()
        .expect("video producer should exist on server");

    // Assert: the server Producer uses H.264 instead of the first codec, VP8.
    assert_eq!(
        server_producer.rtp_parameters().codecs[0].mime_type(),
        MimeType::Video(MimeTypeVideo::H264)
    );

    client_transport
        .close()
        .await
        .expect("failed to close transport");
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_send_transport_without_close_closes_server_transport() {
    // Arrange: start a router and a mediasoup WebRtcTransport.
    let router = create_router().await;
    let server_transport = create_server_transport(&router).await;
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");
    let mut device = Device::new();
    device
        .load(router_rtp_capabilities)
        .await
        .expect("failed to load device");
    let client_transport = device
        .create_send_transport(SendTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create send transport");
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
    client_transport.on_produce(|_, _| async { Ok("producer-1".to_owned()) });

    // Act: establish ICE and DTLS, then drop the transport without calling close().
    let producer = client_transport
        .produce(ProduceOptions::new(audio_track()))
        .await
        .expect("failed to produce audio");
    wait_for_state(&client_transport, TransportState::Connected).await;
    assert_eq!(server_transport.dtls_state(), DtlsState::Connected);

    drop(client_transport);

    // Assert: the Producer is marked closed synchronously while it is still alive.
    assert!(producer.closed());

    // Assert: the server observes DTLS closing even while the Producer is still alive.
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
    drop(producer);
}

#[tokio::test(flavor = "multi_thread")]
async fn closes_video_producer_and_produces_video_again() {
    // Arrange: start a router and a WebRtcTransport for the sending client.
    let router = create_router().await;
    let server_transport = create_server_transport(&router).await;
    let router_rtp_capabilities: RtpCapabilities =
        serde_json::from_value(serde_json::to_value(router.rtp_capabilities()).unwrap())
            .expect("failed to convert router RTP capabilities");

    let mut device = Device::new();
    device
        .load(router_rtp_capabilities)
        .await
        .expect("failed to load device");
    let client_transport = device
        .create_send_transport(SendTransportOptions {
            id: server_transport.id().to_string(),
            ice_parameters: server_transport.ice_parameters().clone(),
            ice_candidates: server_transport.ice_candidates().clone(),
            dtls_parameters: server_transport.dtls_parameters(),
            listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        })
        .await
        .expect("failed to create send transport");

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

    let server_producers: Arc<Mutex<HashMap<String, Producer>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let signaling_transport = server_transport.clone();
    let signaling_producers = Arc::clone(&server_producers);
    client_transport.on_produce(move |kind, rtp_parameters| {
        let signaling_transport = signaling_transport.clone();
        let signaling_producers = Arc::clone(&signaling_producers);
        async move {
            let producer = signaling_transport
                .produce(ProducerOptions::new(kind, rtp_parameters))
                .await
                .map_err(|error| Error::ProduceHandler(error.to_string()))?;
            let id = producer.id().to_string();
            signaling_producers
                .lock()
                .expect("server producers lock")
                .insert(id.clone(), producer);
            Ok(id)
        }
    });

    // Act: produce audio and video, then close the video Producer.
    let audio_producer = client_transport
        .produce(ProduceOptions::new(audio_track()))
        .await
        .expect("failed to produce audio");
    let video_producer = client_transport
        .produce(ProduceOptions::new(video_track()))
        .await
        .expect("failed to produce video");
    wait_for_state(&client_transport, TransportState::Connected).await;

    video_producer
        .close()
        .await
        .expect("failed to close video producer");
    assert!(video_producer.closed());

    // Act: produce video again after closing the second media section.
    let second_video_track = Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
        "stream-video-2".to_owned(),
        "track-video-2".to_owned(),
        "video".to_owned(),
        RtpCodecKind::Video,
        vec![],
    )));
    let second_video_producer = client_transport
        .produce(ProduceOptions::new(second_video_track.clone()))
        .await
        .expect("failed to produce video after closing video producer");
    let second_server_producer = server_producers
        .lock()
        .expect("server producers lock")
        .get(second_video_producer.id())
        .cloned()
        .expect("second video producer should exist on server");

    // Arrange: consume the second video Producer on a DirectTransport to observe RTP.
    let direct_transport = router
        .create_direct_transport(DirectTransportOptions::default())
        .await
        .expect("failed to create direct transport");
    let client_rtp_capabilities = device
        .rtp_capabilities()
        .expect("device should be loaded")
        .clone();
    let second_server_consumer = direct_transport
        .consume(ConsumerOptions::new(
            second_server_producer.id(),
            client_rtp_capabilities,
        ))
        .await
        .expect("failed to create server video consumer");
    let (video_tx, mut video_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let _video_handler = second_server_consumer.on_rtp(move |packet| {
        let _ = video_tx.send(packet.to_vec());
    });

    let second_parameters = second_video_producer.rtp_parameters();
    let second_ssrc = second_parameters.encodings[0].ssrc.unwrap();
    let second_payload_type = second_parameters.codecs[0].payload_type();
    let payload = b"\x67second-video-payload";
    for index in 0..20_u16 {
        second_video_track
            .write_rtp(rtp_packet(
                second_payload_type,
                index,
                u32::from(index) * 3000,
                second_ssrc,
                payload,
            ))
            .await
            .expect("failed to write second video RTP");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Assert: RTP from the new video Producer reaches the server.
    let received = timeout(Duration::from_secs(10), video_rx.recv())
        .await
        .expect("second video packet timeout")
        .expect("second video packet channel closed");
    assert_contains_payload(&received, payload);

    assert!(!audio_producer.closed());
    client_transport
        .close()
        .await
        .expect("failed to close transport");
}
