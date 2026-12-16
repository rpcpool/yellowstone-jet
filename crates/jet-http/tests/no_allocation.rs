//! Proves that the plain-TCP server and client allocate nothing once running: every request,
//! response, connect and close runs in the formatted memory.
//!
//! A counting global allocator counts allocations on the thread under test only.

mod common;

use {
    common::{Client, Routes, TEST_LAYOUT, server_memory},
    jet_http::{
        Config, Server,
        client::{self, ClientConfig, ClientMemory, ClientParams, Endpoint},
    },
    std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
        io::Read,
        net::{TcpListener, TcpStream},
        sync::atomic::{AtomicUsize, Ordering},
        thread,
        time::Duration,
    },
};

struct CountingAllocator;

/// Allocations made by threads that set `COUNTED`.
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    // Const-initialized and without a destructor, so reading it never allocates.
    static COUNTED: Cell<bool> = const { Cell::new(false) };
}

// SAFETY: forwards every call to `System` unchanged; only counts.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTED.with(Cell::get) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: same contract as the caller's.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: same contract as the caller's.
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if COUNTED.with(Cell::get) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: same contract as the caller's.
        unsafe { System.realloc(pointer, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

#[test]
fn serving_plain_tcp_allocates_nothing_on_the_server_thread() {
    let config = Config {
        // Small, so pipelines make connections yield and wait on the ready queue.
        drive_budget: 2,
        max_body_bytes: 1024,
        ..Config::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = Server::new(listener, config, server_memory(&TEST_LAYOUT), Routes).unwrap();
    let shutdown = server.shutdown_handle();
    let thread = thread::spawn(move || {
        COUNTED.with(|counted| counted.set(true));
        server.run()
    });

    let connect = || {
        let client = TcpStream::connect(address).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Client::new(client)
    };

    // Keep-alive, many connections opened and closed (slots reused).
    for _ in 0..50 {
        let mut client = connect();
        for _ in 0..5 {
            assert_eq!(client.get("/hello").body, b"hello");
        }
    }
    // A pipeline long enough to yield many times, with bodies.
    let mut client = connect();
    client.send(&b"POST /echo HTTP/1.1\r\ncontent-length: 5\r\n\r\nhello".repeat(100));
    for _ in 0..100 {
        assert_eq!(client.read_reply(false).body, b"hello");
    }
    // Large responses that fill the socket and block.
    client.send(&b"GET /big?n=12000 HTTP/1.1\r\n\r\n".repeat(50));
    for _ in 0..50 {
        assert_eq!(client.read_reply(false).body.len(), 12000);
    }
    // A response too large for the send buffer: the 500 fallback.
    assert_eq!(client.get("/big?n=20000").status, 500);
    // Refusals of every kind, each closing its connection.
    for (request, status) in [
        (&b"garbage\r\n\r\n"[..], 400),
        (b"POST / HTTP/1.1\r\ncontent-length: 5000\r\n\r\n", 413),
        (
            b"POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n",
            501,
        ),
        (b"POST / HTTP/1.1\r\nexpect: magic\r\n\r\n", 417),
    ] {
        let mut client = connect();
        client.send(request);
        assert_eq!(client.read_reply(false).status, status);
        assert!(client.is_closed_by_server());
    }
    // 100-continue, HEAD, and a client that half-closes.
    let mut client = connect();
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 2\r\nexpect: 100-continue\r\n\r\n");
    assert_eq!(client.read_reply(false).status, 100);
    client.send(b"hi");
    assert_eq!(client.read_reply(false).body, b"hi");
    client.send(b"HEAD /hello HTTP/1.1\r\n\r\n");
    client
        .stream
        .get_mut()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    assert_eq!(client.read_reply(true).status, 200);
    let mut rest = Vec::new();
    client.stream.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());

    shutdown.shutdown();
    thread.join().unwrap().unwrap();
    assert_eq!(ALLOCATIONS.load(Ordering::Relaxed), 0);
}

#[test]
fn a_plain_tcp_client_allocates_nothing_after_new() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = Server::new(
        listener,
        Config::default(),
        server_memory(&TEST_LAYOUT),
        Routes,
    );
    let server = server.unwrap();
    let shutdown = server.shutdown_handle();
    let server_thread = thread::spawn(move || server.run());

    let params = ClientParams {
        max_connections: 4,
        request_bytes: 8 * 1024,
        response_bytes: 16 * 1024,
    };
    let footprint = params.footprint().unwrap();
    let mut allocation = vec![0u8; footprint + ClientParams::ALIGNMENT];
    let offset = allocation.as_ptr().align_offset(ClientParams::ALIGNMENT);
    let memory = ClientMemory::format(&mut allocation[offset..offset + footprint], &params);
    let endpoint = Endpoint::plain("127.0.0.1", address.port()).unwrap();
    let mut client =
        client::Client::new(endpoint, ClientConfig::default(), memory.unwrap()).unwrap();

    COUNTED.with(|counted| counted.set(true));
    let mut completed = 0;
    let mut bodies_ok = true;
    for round in 0..50 {
        // A full set of requests in flight; every fifth round asks the server to close, so
        // connections are opened again.
        for _ in 0..params.max_connections {
            let mut writer = client.request("POST", "/echo").unwrap();
            if round % 5 == 0 {
                writer = writer.header("connection", "close");
            }
            writer.send(b"hello").unwrap();
        }
        while client.in_flight_count() > 0 {
            client
                .poll(Duration::from_millis(50), |completion| {
                    completed += 1;
                    bodies_ok &= completion
                        .result
                        .is_ok_and(|response| response.body() == b"hello");
                })
                .unwrap();
        }
    }
    COUNTED.with(|counted| counted.set(false));

    shutdown.shutdown();
    server_thread.join().unwrap().unwrap();
    assert_eq!(completed, 50 * params.max_connections);
    assert!(bodies_ok);
    assert_eq!(ALLOCATIONS.load(Ordering::Relaxed), 0);
}
