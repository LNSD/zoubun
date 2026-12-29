//! A node behind HTTP that compresses its replies.

use std::{
    io::Write as _,
    sync::atomic::{
        AtomicUsize,
        Ordering,
    },
    time::Duration,
};

use bytes::Bytes;
use tokio::{
    io::{
        AsyncReadExt as _,
        AsyncWriteExt as _,
    },
    net::{
        TcpListener,
        TcpStream,
    },
};
use zoubun_extractor_evm_rpc::rpc::{
    HttpTransport,
    Transport as _,
};
use zoubun_extractor_evm_rpc_testing::node::ScriptedNode;

use crate::world::World;

fn compress(encoding: &str, plain: &[u8]) -> Vec<u8> {
    let written = "memory should take it";
    match encoding {
        "zstd" => zstd::encode_all(plain, 0).expect(written),
        "br" => {
            let mut packed = Vec::new();
            let mut writer = brotli::CompressorWriter::new(&mut packed, 4096, 5, 20);
            writer.write_all(plain).expect(written);
            drop(writer);
            packed
        }
        "gzip" => {
            let mut writer = flate2::write::GzEncoder::new(Vec::new(), Default::default());
            writer.write_all(plain).expect(written);
            writer.finish().expect(written)
        }
        _ => plain.to_vec(),
    }
}

/// Answers every request of one connection from `node`. Counts them in `answered`.
async fn serve(mut stream: TcpStream, node: ScriptedNode, encoding: &str, answered: &AtomicUsize) {
    let mut received = Vec::new();
    loop {
        let end = b"\r\n\r\n";
        let head = received.windows(4).position(|bytes| bytes == end);
        let request = head.and_then(|head| {
            let text = String::from_utf8_lossy(&received[..head]).to_lowercase();
            let field = |name: &str| {
                let mut lines = text.lines();
                lines.find_map(|line| line.strip_prefix(name).map(str::to_owned))
            };
            let length = field("content-length: ")?.parse::<usize>().ok()?;
            let accepted = field("accept-encoding: ").unwrap_or_default();
            let body = received.get(head + 4..head + 4 + length)?.to_vec();
            Some((head + 4 + length, accepted, body))
        });
        let Some((length, accepted, body)) = request else {
            if stream.read_buf(&mut received).await.unwrap_or(0) == 0 {
                return;
            }
            continue;
        };
        received.drain(..length);
        for encoding in ["zstd", "br", "gzip"] {
            assert!(
                accepted.contains(encoding),
                "{encoding} is not in '{accepted}'"
            );
        }
        let plain = node.send(Bytes::from(body)).await;
        let reply = compress(encoding, &plain.expect("the node should answer"));
        let header = match encoding {
            "plain" => String::new(),
            _ => format!("content-encoding: {encoding}\r\n"),
        };
        let length = reply.len();
        let head = format!("HTTP/1.1 200 OK\r\n{header}content-length: {length}\r\n\r\n");
        let sent = stream.write_all(&[head.as_bytes(), &reply].concat()).await;
        if sent.is_err() {
            return;
        }
        answered.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn run_with_compressed_replies_stores_the_same_rows_as_with_plain_ones() {
    for encoding in ["plain", "zstd", "br", "gzip"] {
        //* Given
        let mut world = World::new(&[0, 6, 2, 13, 1]);
        world.config.poll_interval = Duration::from_millis(10);
        world.node.change(|chain| chain.finalize(3));
        let listener = TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("a port should be free");
        let address = listener.local_addr().expect("it should have an address");
        let transport = HttpTransport::create(&format!("http://{address}"));
        let transport = transport.expect("the URL should be valid");
        let answered = AtomicUsize::new(0);
        let connections = async {
            let mut open = futures::stream::FuturesUnordered::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.expect("a client should connect");
                        open.push(serve(stream, world.node.clone(), encoding, &answered));
                    }
                    Some(()) = futures::StreamExt::next(&mut open) => {}
                }
            }
        };

        //* When
        tokio::select! {
            () = connections => {}
            () = world.run_through_to(transport, [6; 3]) => {}
        }

        //* Then
        world.assert_equals_chain().await;
        let answered = answered.load(Ordering::Relaxed);
        assert!(
            answered > 6,
            "each block came as {encoding}, not {answered}"
        );
    }
}
