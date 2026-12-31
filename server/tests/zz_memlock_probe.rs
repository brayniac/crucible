//! THROWAWAY (CRUCIBLE-83 evidence, not committed).
mod common;
use common::TestServer;
use std::io::{Read, Write};
use std::time::Duration;

#[test]
fn probe() {
    let server = TestServer::start(common::resp_ping, |port, shutdown| {
        let config = common::config(&format!(
            "[workers]\nthreads = 2\n[cache]\nbackend = \"segment\"\nheap_size = \"128MB\"\nsegment_size = \"32MB\"\nmax_value_size = \"31MB\"\nhashtable_power = 16\n[[listener]]\nprotocol = \"resp\"\naddress = \"127.0.0.1:{port}\"\n"
        ))?;
        let cache = segcache::SegCache::builder()
            .heap_size(config.cache.heap_size)
            .segment_size(config.cache.segment_size)
            .hashtable_power(config.cache.hashtable_power)
            .build()
            .map_err(|e| format!("{e:?}"))?;
        common::run(&config, cache, shutdown, Duration::from_secs(1))
    });
    let value = vec![b'x'; 1 << 20];
    let mut set = format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", value.len()).into_bytes();
    set.extend_from_slice(&value);
    set.extend_from_slice(b"\r\n");
    let want = (1 << 20) + 10 + 2; // "$1048576\r\n" + value + "\r\n"
    let server = std::sync::Arc::new(server);
    let set = std::sync::Arc::new(set);
    let threads: Vec<_> = (0..4).map(|_| {
        let server = server.clone();
        let set = set.clone();
        std::thread::spawn(move || {
            let set = &*set;
    let secs: u64 = std::env::var("PROBE_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(600);
            let end = std::time::Instant::now() + Duration::from_secs(secs);
            let (mut ok, mut closed) = (0u64, 0u64);
            while std::time::Instant::now() < end {
                let mut s = server.connect();
                s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
                s.write_all(&set).unwrap();
                let mut b = [0u8; 5];
                s.read_exact(&mut b).unwrap();
                for _ in 0..20 {
                    let before = server::metrics::SEND_FAILURES.value();
                    s.write_all(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n").unwrap();
                    let mut got = 0;
                    let mut buf = vec![0u8; 1 << 16];
                    let mut eof = false;
                    while got < want {
                        match s.read(&mut buf) {
                            Ok(0) => { eprintln!("PROBE eof"); eof = true; break; }
                            Err(e) => { eprintln!("PROBE read error {e}"); eof = true; break; }
                            Ok(n) => got += n,
                        }
                    }
                    if eof {
                        closed += 1;
                        std::thread::sleep(Duration::from_millis(20));
                        let after = server::metrics::SEND_FAILURES.value();
                        eprintln!("PROBE closed after {got} bytes; SEND_FAILURES {before} -> {after}; zc_copy_fallbacks {}", server::metrics::ZC_COPY_FALLBACKS.value());
                        break;
                    }
                    ok += 1;
                }
            }
            (ok, closed)
        })
    }).collect();
    let (mut ok, mut closed) = (0, 0);
    for t in threads { let (o, c) = t.join().unwrap(); ok += o; closed += c; }
    eprintln!("PROBE done: {ok} full replies, {closed} closed; SEND_FAILURES {}", server::metrics::SEND_FAILURES.value());
}
