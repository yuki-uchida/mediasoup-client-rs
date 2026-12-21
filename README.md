# mediasoup-client-rs

Rust port of mediasoup-client, not affiliated with the mediasoup project.

This crate ports the receive and send sides of
[mediasoup-client](https://github.com/versatica/mediasoup-client) (ISC) on top
of [webrtc-rs](https://github.com/webrtc-rs/webrtc) 0.21. It reuses
`mediasoup-types` for the signaling data structures so JSON from a mediasoup
server can be deserialized directly into the client types.

## Status (M2: receive and send)

Implemented:

- `Device::load`, `rtp_capabilities`, `can_produce`, `create_recv_transport`,
  `create_send_transport`
- `RecvTransport::consume`, `on_connect`, `state`, `close`
- `Consumer` with `id`, `producer_id`, `kind`, `rtp_parameters`, async
  `track()` (resolves to `Arc<dyn webrtc::media_stream::track_remote::TrackRemote>`
  once the first RTP packet arrives), `pause`, `resume`, and `close`
- `SendTransport::produce`, `on_connect`, `on_produce`, `state`, `close`
- `Producer` with `id`, `kind`, `rtp_parameters`, `track()`, `pause`, `resume`,
  and `close`. The local track is a webrtc-rs `TrackLocal`
  (`TrackLocalStaticRTP` or `TrackLocalStaticSample`); the application writes
  packets or samples to it.
- Simulcast through `ProduceOptions::encodings`, using `mediasoup-types`
  `RtpEncodingParameters` with RIDs. The RTP parameters include the matching
  SSRCs, and both layers are carried over the same transport.
- ORTC capability matching ported from `ortc.ts`
- Remote SDP offer and answer generation ported from `RemoteSdp.ts` /
  `RemoteMediaSection.ts`

Not implemented yet:

- DataChannels (`produce_data` / `consume_data`)
- `Producer::replace_track`, codec options, and SVC layer control
- Browser handler detection (the only handler targets webrtc 0.21)

`Consumer::track()` returns the raw webrtc-rs `TrackRemote`. Decoding is left
to the application; poll it for `TrackRemoteEvent::OnRtpPacket(packet)`.

## Usage

```rust,no_run
use mediasoup_client_rs::mediasoup_types::data_structures::{
    DtlsParameters, IceCandidate, IceParameters,
};
use mediasoup_client_rs::mediasoup_types::rtp_parameters::{
    MediaKind, RtpCapabilities, RtpParameters,
};
use mediasoup_client_rs::webrtc::media_stream::track_remote::{
    TrackRemoteEvent,
};
use mediasoup_client_rs::{
    ConsumeOptions, Device, Error, RecvTransportOptions, Result,
};

async fn receive(
    router_rtp_capabilities: RtpCapabilities,
    transport_id: String,
    ice_parameters: IceParameters,
    ice_candidates: Vec<IceCandidate>,
    dtls_parameters: DtlsParameters,
    consumer_id: String,
    producer_id: String,
    kind: MediaKind,
    rtp_parameters: RtpParameters,
) -> Result<()> {
    let mut device = Device::new();
    device.load(router_rtp_capabilities).await?;

    let transport = device
        .create_recv_transport(RecvTransportOptions::new(
            transport_id,
            ice_parameters,
            ice_candidates,
            dtls_parameters,
        ))
        .await?;

    // The application performs signaling here: send the DTLS parameters to
    // the mediasoup server and call transport.connect().
    transport.on_connect(move |dtls_parameters| async move {
        // signal_connect_transport(dtls_parameters).await
        let _ = dtls_parameters;
        Ok::<(), Error>(())
    });

    let consumer = transport
        .consume(ConsumeOptions::new(
            consumer_id,
            producer_id,
            kind,
            rtp_parameters,
        ))
        .await?;

    let track = consumer.track().await?;
    while let Some(event) = track.poll().await {
        if let TrackRemoteEvent::OnRtpPacket(packet) = event {
            println!(
                "received RTP ssrc={} payload_type={}",
                packet.header.ssrc, packet.header.payload_type
            );
            break;
        }
    }

    Ok(())
}
```

`load`, `create_recv_transport`, `consume`, and the `Consumer` lifecycle
methods are async because they drive webrtc-rs's `RTCPeerConnection`.

For local tests where mediasoup listens on `127.0.0.1`, set
`RecvTransportOptions::listen_ip = Some(IpAddr::V4(Ipv4Addr::LOCALHOST))`.
By default the client binds `0.0.0.0` and gathers candidates on all
non-loopback interfaces.

## License

ISC. See [LICENSE](LICENSE). The copyright notice of mediasoup-client is
preserved.
