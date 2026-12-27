//! Connections: length-prefixed requests in, responses out in the same order.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, bail, ensure};
use bytes::{Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::messages::{ApiKey, RequestKind, ResponseKind};
use kafka_protocol::protocol::{StrBytes, decode_request_header_from_buffer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, warn};

use crate::frame::Frame;
use crate::group::Client;
use crate::handlers::{APIS, Broker, api_versions};

/// Kafka's `socket.request.max.bytes`.
pub(crate) const MAX_REQUEST: usize = 100 * 1024 * 1024;

/// Accepts connections, and looks after groups, transactions and logs, until the task is dropped.
pub async fn serve(listener: TcpListener, broker: Arc<Broker>) {
    broker.calls.answer_with(&broker);
    broker.resume_transactions().await;
    tokio::select! {
        () = accept(listener, &broker) => {}
        () = broker.run_takeovers() => {}
        () = broker.run_group_timers() => {}
        () = broker.run_transaction_timeouts() => {}
        () = broker.run_upkeep() => {}
    }
}

async fn accept(listener: TcpListener, broker: &Arc<Broker>) {
    loop {
        match listener.accept().await {
            Ok((socket, peer)) => {
                let broker = Arc::clone(broker);
                tokio::spawn(async move {
                    match connection(socket, peer, &broker).await {
                        Ok(()) => debug!("{peer} disconnected"),
                        Err(e) => warn!("closing connection from {peer}: {e:#}"),
                    }
                });
            }
            Err(e) => {
                // Typically out of file descriptors; retrying at once would spin.
                warn!("accept failed: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

async fn connection(socket: TcpStream, peer: SocketAddr, broker: &Broker) -> anyhow::Result<()> {
    socket.set_nodelay(true)?;
    let (read, mut write) = socket.into_split();
    let mut read = BufReader::with_capacity(64 * 1024, read);
    let mut client = Client { id: StrBytes::default(), host: format!("/{}", peer.ip()) };
    // Requests are handled one at a time: clients rely on responses, and on
    // pipelined produce requests, staying in order.
    while let Some(request) = read_frame(&mut read, MAX_REQUEST).await? {
        if let Some(mut response) = process(request, broker, &mut client).await? {
            write.write_all_buf(&mut response).await?;
        }
    }
    Ok(())
}

pub(crate) async fn read_frame(
    read: &mut (impl AsyncRead + Unpin),
    max: usize,
) -> anyhow::Result<Option<Bytes>> {
    let len = match read.read_u32().await {
        Ok(len) => len as usize,
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    // 8 bytes hold the API key, version and correlation id.
    ensure!((8..=max).contains(&len), "invalid request size {len}");
    // Grow as data arrives, so that a bare length cannot claim much memory.
    let mut frame = BytesMut::with_capacity(len.min(1 << 20));
    let mut rest = read.take(len as u64);
    while frame.len() < len {
        ensure!(rest.read_buf(&mut frame).await? > 0, "connection closed in mid-request");
    }
    Ok(Some(frame.freeze()))
}

async fn process(mut request: Bytes, broker: &Broker, client: &mut Client) -> anyhow::Result<Option<Frame>> {
    let key = i16::from_be_bytes([request[0], request[1]]);
    let version = i16::from_be_bytes([request[2], request[3]]);
    let correlation_id = i32::from_be_bytes([request[4], request[5], request[6], request[7]]);
    let Some(&(api, min, max)) = APIS.iter().find(|a| a.0 as i16 == key) else {
        bail!("unsupported API key {key}");
    };
    if !(min..=max).contains(&version) {
        // A newer client asks with its own version first. The answer goes out in
        // version 0, which every client understands, and it then steps down.
        ensure!(api == ApiKey::ApiVersions, "unsupported {api:?} version {version}");
        let response = api_versions(ResponseError::UnsupportedVersion.code(), 0);
        return Frame::new(correlation_id, &ResponseKind::ApiVersions(response), 0).map(Some);
    }
    let header = decode_request_header_from_buffer(&mut request).context("bad request header")?;
    let id = header.client_id.unwrap_or_default();
    if client.id != id {
        // A copy, because `id` keeps the whole request in memory.
        client.id = StrBytes::from_string(id.as_str().to_owned());
    }
    let decoded = RequestKind::decode(api, &mut request, version)
        .with_context(|| format!("bad {api:?} v{version} request"))?;
    match broker.handle(decoded, version, client).await? {
        Some(response) => Frame::new(correlation_id, &response, version)
            .with_context(|| format!("encoding {api:?} v{version} response"))
            .map(Some),
        None => Ok(None),
    }
}
