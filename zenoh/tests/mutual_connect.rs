//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//
//! Two peers that list each other in `connect` stop dialling once they are connected, whichever
//! of them opened the transport (BER-2629). Without multilink a peer refuses a link beside the
//! transport it holds, so the other's dial is refused while that transport carries both; its
//! connector used to redial on its retry period for as long as the transport lived.
//!
//! Each peer dials the other through a gated forwarder that counts the connections it forwards.
//! Both peers open with both gates shut, so neither reaches the other. Then one gate opens, and
//! that peer's dial opens the transport; once it is up the other gate opens, and the other
//! peer's dial is refused beside it. Each order is a test. Multicast scouting and gossip are
//! off: the peers meet through `connect` alone, and only through the forwarders.

use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use zenoh::{Config, Session};
use zenoh_test::get_free_tcp_port;

/// A retry period short enough that a connector redialling shows within the settle time.
const RETRY_MS: u64 = 50;
const SETTLE: Duration = Duration::from_secs(2);
const CONNECT_WITHIN: Duration = Duration::from_secs(10);

/// A forwarder on a free port to a peer's listener.
struct Gate {
    port: u16,
    /// Shut, each connection is closed as soon as it is accepted, so a dial through it fails.
    open: Arc<AtomicBool>,
    /// The connections forwarded while open.
    forwarded: Arc<AtomicUsize>,
}

impl Gate {
    fn to(target: u16) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let open = Arc::new(AtomicBool::new(false));
        let forwarded = Arc::new(AtomicUsize::new(0));
        std::thread::spawn({
            let (open, forwarded) = (open.clone(), forwarded.clone());
            move || {
                for downstream in listener.incoming() {
                    let Ok(downstream) = downstream else { return };
                    if !open.load(Ordering::SeqCst) {
                        continue;
                    }
                    forwarded.fetch_add(1, Ordering::SeqCst);
                    let Ok(upstream) = TcpStream::connect(("127.0.0.1", target)) else {
                        continue;
                    };
                    for (from, to) in [
                        (
                            downstream.try_clone().unwrap(),
                            upstream.try_clone().unwrap(),
                        ),
                        (upstream, downstream),
                    ] {
                        std::thread::spawn(move || copy(from, to));
                    }
                }
            }
        });
        Self {
            port,
            open,
            forwarded,
        }
    }

    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
    }

    fn forwarded(&self) -> usize {
        self.forwarded.load(Ordering::SeqCst)
    }
}

fn copy(mut from: TcpStream, mut to: TcpStream) {
    let mut buf = [0_u8; 16_384];
    while let Ok(n) = from.read(&mut buf) {
        if n == 0 || to.write_all(&buf[..n]).is_err() {
            break;
        }
    }
    let _ = to.shutdown(Shutdown::Write);
}

fn peer_config(listen: u16, connect: u16) -> Config {
    let mut config = Config::default();
    config.insert_json5("mode", r#""peer""#).unwrap();
    config
        .insert_json5(
            "listen/endpoints",
            &format!(r#"["tcp/127.0.0.1:{listen}"]"#),
        )
        .unwrap();
    config
        .insert_json5(
            "connect/endpoints",
            &format!(r#"["tcp/127.0.0.1:{connect}"]"#),
        )
        .unwrap();
    config
        .insert_json5(
            "connect/retry",
            &format!(
                "{{ period_init_ms: {RETRY_MS}, period_max_ms: {RETRY_MS}, period_increase_factor: 1 }}"
            ),
        )
        .unwrap();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    config
        .insert_json5("scouting/gossip/enabled", "false")
        .unwrap();
    config
}

async fn connected(a: &Session, b: &Session) -> bool {
    a.info().peers_zid().await.any(|zid| zid == b.zid())
}

/// Opens two peers with their gates shut, lets `first` dial through, and once the transport is
/// up lets `second` dial through; then requires both to stop dialling.
async fn the_second_dial_is_refused_and_stops(first_is_a: bool) {
    zenoh_util::init_log_from_env_or("error");
    let (a_port, b_port) = (get_free_tcp_port(), get_free_tcp_port());
    let (to_a, to_b) = (Gate::to(a_port), Gate::to(b_port));

    // `open` returns after the scouting delay; with the gates shut, neither connector has
    // reached the other.
    let a = zenoh::open(peer_config(a_port, to_b.port)).await.unwrap();
    let b = zenoh::open(peer_config(b_port, to_a.port)).await.unwrap();
    assert!(
        !connected(&a, &b).await,
        "the peers met with both gates shut"
    );

    // B dials through `to_a`, A through `to_b`.
    let (first, second) = if first_is_a {
        (&to_b, &to_a)
    } else {
        (&to_a, &to_b)
    };
    first.open();
    let start = Instant::now();
    while !connected(&a, &b).await {
        assert!(
            start.elapsed() < CONNECT_WITHIN,
            "the first dial opened no transport"
        );
        tokio::time::sleep(Duration::from_millis(RETRY_MS)).await;
    }
    second.open();

    // A connector can have one dial still due as it stops. What is counted is the dialling
    // after that: ten retry periods on, a connector that stopped dials no more.
    tokio::time::sleep(Duration::from_millis(10 * RETRY_MS)).await;
    let dials = || (first.forwarded(), second.forwarded());
    let refused = dials();
    assert!(
        refused.0 >= 1 && refused.1 >= 1,
        "THE CONTROL: each peer dialled the other through its open gate: {refused:?}"
    );
    tokio::time::sleep(SETTLE).await;
    assert_eq!(
        dials(),
        refused,
        "a connector went on dialling a peer it was connected to, every {RETRY_MS} ms"
    );
    assert!(connected(&a, &b).await, "the transport stayed up");

    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dial_refused_beside_a_transport_b_opened_stops() {
    the_second_dial_is_refused_and_stops(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dial_refused_beside_a_transport_a_opened_stops() {
    the_second_dial_is_refused_and_stops(true).await;
}
