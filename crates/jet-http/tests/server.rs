//! End-to-end tests: a real server on a loopback socket, driven by a blocking client.

mod common;

use {
    common::{TEST_LAYOUT, TestServer, pattern, server_memory},
    jet_http::{Config, ConfigError, IdleStrategy, Server, ServerError, ServerParams, handler_fn},
    std::{
        io::{BufRead, Read, Write},
        net::TcpListener,
        thread,
        time::Duration,
    },
};

fn config() -> Config {
    Config::default()
}

// ---- Plain TCP: requests and responses ----

#[test]
fn get_returns_the_handlers_response() {
    let server = TestServer::start(config());
    let reply = server.connect().get("/hello");
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, b"hello");
    assert_eq!(
        reply.header("content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(reply.header("connection"), Some("keep-alive"));
}

#[test]
fn handler_can_answer_with_an_error_status() {
    let server = TestServer::start(config());
    let reply = server.connect().get("/missing");
    assert_eq!(reply.status, 404);
}

#[test]
fn post_body_reaches_the_handler() {
    let server = TestServer::start(config());
    let reply = server.connect().post("/echo", b"payload");
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, b"payload");
    assert_eq!(reply.header("x-method"), Some("POST"));
}

#[test]
fn empty_post_body_is_an_empty_slice() {
    let server = TestServer::start(config());
    let reply = server.connect().post("/echo", b"");
    assert_eq!(reply.status, 200);
    assert!(reply.body.is_empty());
}

#[test]
fn request_headers_are_visible_to_the_handler() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"GET /headers HTTP/1.1\r\nX-Probe:   found  \r\n\r\n");
    assert_eq!(client.read_reply(false).body, b"found");
    assert_eq!(client.get("/headers").body, b"none");
}

#[test]
fn head_request_gets_the_length_but_no_body() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"HEAD /hello HTTP/1.1\r\n\r\n");
    let reply = client.read_reply(true);
    assert_eq!(reply.status, 200);
    assert_eq!(reply.header("content-length"), Some("5"));
    // The connection is still in sync: the next response starts cleanly.
    assert_eq!(client.get("/hello").body, b"hello");
}

// ---- Keep-alive, pipelining and framing ----

#[test]
fn keep_alive_serves_many_requests_on_one_connection() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    for round in 0..20 {
        let body = format!("round {round}");
        assert_eq!(client.post("/echo", body.as_bytes()).body, body.as_bytes());
    }
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    let mut batch = Vec::new();
    for round in 0..50 {
        let body = format!("n{round}");
        batch.extend_from_slice(
            format!(
                "POST /echo HTTP/1.1\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    }
    client.send(&batch);
    for round in 0..50 {
        assert_eq!(
            client.read_reply(false).body,
            format!("n{round}").as_bytes()
        );
    }
}

#[test]
fn request_sent_one_byte_at_a_time_is_still_answered() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    let request = b"POST /echo HTTP/1.1\r\ncontent-length: 5\r\n\r\nhello";
    for byte in request {
        client.send(&[*byte]);
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(client.read_reply(false).body, b"hello");
}

#[test]
fn connection_close_header_closes_after_the_response() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"GET /hello HTTP/1.1\r\nconnection: close\r\n\r\n");
    let reply = client.read_reply(false);
    assert_eq!(reply.header("connection"), Some("close"));
    assert!(client.is_closed_by_server());
}

#[test]
fn http_1_0_closes_after_the_response() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"GET /hello HTTP/1.0\r\n\r\n");
    assert_eq!(client.read_reply(false).body, b"hello");
    assert!(client.is_closed_by_server());
}

#[test]
fn client_that_half_closes_still_gets_its_response() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"GET /hello HTTP/1.1\r\n\r\n");
    client
        .stream
        .get_mut()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    assert_eq!(client.read_reply(false).body, b"hello");
    assert!(client.is_closed_by_server());
}

#[test]
fn expect_100_continue_gets_an_interim_response_before_the_body() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 4\r\nexpect: 100-continue\r\n\r\n");
    // The interim response arrives while the body is still unsent.
    let interim = client.read_reply(false);
    assert_eq!(interim.status, 100);
    client.send(b"data");
    let reply = client.read_reply(false);
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body, b"data");
}

#[test]
fn expect_100_continue_with_a_complete_body_gets_no_interim_response() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 4\r\nexpect: 100-continue\r\n\r\ndata");
    // The first response read is the final one.
    assert_eq!(client.read_reply(false).status, 200);
}

// ---- Refusals ----

#[test]
fn malformed_request_is_answered_400_and_closed() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"NOT HTTP AT ALL\r\n\r\n");
    assert_eq!(client.read_reply(false).status, 400);
    assert!(client.is_closed_by_server());
}

#[test]
fn oversized_head_is_answered_431() {
    let server = TestServer::start(Config {
        max_head_bytes: 128,
        ..config()
    });
    let mut client = server.connect();
    let padding = "a".repeat(200);
    client.send(format!("GET /hello HTTP/1.1\r\nx-pad: {padding}\r\n\r\n").as_bytes());
    assert_eq!(client.read_reply(false).status, 431);
    assert!(client.is_closed_by_server());
}

#[test]
fn head_that_never_ends_is_answered_431_before_the_limit_is_far_exceeded() {
    let server = TestServer::start(Config {
        max_head_bytes: 128,
        ..config()
    });
    let mut client = server.connect();
    // No blank line ever follows.
    client.send(format!("GET /hello HTTP/1.1\r\nx-pad: {}", "a".repeat(200)).as_bytes());
    assert_eq!(client.read_reply(false).status, 431);
}

#[test]
fn body_limit_is_inclusive_and_one_past_is_answered_413_without_reading_the_body() {
    let server = TestServer::start(Config {
        max_body_bytes: 16,
        ..config()
    });
    assert_eq!(server.connect().post("/echo", &[b'x'; 16]).status, 200);

    let mut client = server.connect();
    // The head alone is enough: the body is never sent.
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 17\r\n\r\n");
    assert_eq!(client.read_reply(false).status, 413);
    assert!(client.is_closed_by_server());
}

#[test]
fn chunked_request_is_answered_501() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"POST /echo HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n");
    assert_eq!(client.read_reply(false).status, 501);
    assert!(client.is_closed_by_server());
}

#[test]
fn unsupported_expectation_is_answered_417() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 1\r\nexpect: magic\r\n\r\n");
    assert_eq!(client.read_reply(false).status, 417);
}

#[test]
fn conflicting_content_lengths_are_answered_400() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\nab");
    assert_eq!(client.read_reply(false).status, 400);
}

#[test]
fn a_refused_request_does_not_affect_other_connections() {
    let server = TestServer::start(config());
    let mut bad = server.connect();
    bad.send(b"garbage\r\n\r\n");
    assert_eq!(bad.read_reply(false).status, 400);
    assert_eq!(server.connect().get("/hello").status, 200);
}

// ---- Buffer limits, backpressure and budget ----

#[test]
fn response_filling_the_send_buffer_arrives_and_one_byte_more_becomes_500() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    // Find the largest body that fits by asking; then check the next size fails cleanly.
    let mut largest = 0;
    for length in (16 * 1024 - 200..16 * 1024).rev() {
        let reply = client.get(&format!("/big?n={length}"));
        if reply.status == 200 {
            assert_eq!(reply.body, pattern(length));
            largest = length;
            break;
        }
        assert_eq!(reply.status, 500);
        assert_eq!(reply.body, b"response too large for the send buffer");
    }
    assert!(largest > 16 * 1024 - 200, "no size fit");
    let reply = client.get(&format!("/big?n={}", largest + 1));
    assert_eq!(reply.status, 500);
    // The connection is still usable after the fallback.
    assert_eq!(client.get("/hello").body, b"hello");
}

#[test]
fn request_body_at_the_default_limit_is_received_whole() {
    let server = TestServer::start(config());
    let body = pattern(config().max_body_bytes);
    assert_eq!(server.connect().post("/echo", &body).body, body);
}

#[test]
fn responses_larger_than_the_socket_buffers_reach_a_slow_reader_intact() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    // 300 responses of 12 KiB: far more than the kernel buffers, so the server's writes
    // block and resume many times.
    let length = 12 * 1024;
    let request = format!("GET /big?n={length} HTTP/1.1\r\n\r\n");
    client.send(request.repeat(300).as_bytes());
    thread::sleep(Duration::from_millis(200));
    let expected = pattern(length);
    for _ in 0..300 {
        assert_eq!(client.read_reply(false).body, expected);
    }
    assert_eq!(client.get("/hello").body, b"hello");
}

#[test]
fn many_pipelined_responses_arrive_in_order() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    let mut batch = String::new();
    for round in 0..10 {
        batch.push_str(&format!("GET /big?n={} HTTP/1.1\r\n\r\n", 10_000 + round));
    }
    client.send(batch.as_bytes());
    for round in 0..10 {
        assert_eq!(client.read_reply(false).body, pattern(10_000 + round));
    }
}

#[test]
fn budget_of_one_still_answers_a_long_pipeline_in_order() {
    let server = TestServer::start(Config {
        drive_budget: 1,
        ..config()
    });
    let mut client = server.connect();
    let mut batch = Vec::new();
    for round in 0..200 {
        let body = format!("n{round}");
        batch.extend_from_slice(
            format!(
                "POST /echo HTTP/1.1\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        );
    }
    client.send(&batch);
    for round in 0..200 {
        assert_eq!(
            client.read_reply(false).body,
            format!("n{round}").as_bytes()
        );
    }
}

#[test]
fn a_busy_pipeline_does_not_starve_another_client() {
    let server = TestServer::start(Config {
        drive_budget: 1,
        ..config()
    });
    // A client that keeps the server busy: thousands of requests whose responses it never
    // reads until the end.
    let mut busy = server.connect();
    let busy_requests = 5000;
    busy.send(&b"GET /hello HTTP/1.1\r\n\r\n".repeat(busy_requests));
    // Another client is still answered while the busy one is being served.
    let mut other = server.connect();
    assert_eq!(other.get("/hello").body, b"hello");
    for _ in 0..busy_requests {
        assert_eq!(busy.read_reply(false).status, 200);
    }
}

// ---- Capacity and timeouts ----

#[test]
fn connection_beyond_max_connections_is_closed_without_a_response() {
    let server = TestServer::start_with(
        config(),
        &ServerParams {
            max_connections: 2,
            ..TEST_LAYOUT
        },
        common::Routes,
    );
    let mut first = server.connect();
    let mut second = server.connect();
    // Both are admitted: they answer.
    assert_eq!(first.get("/hello").status, 200);
    assert_eq!(second.get("/hello").status, 200);

    let mut third = server.connect();
    assert!(third.is_closed_by_server());

    // A freed slot is reused.
    drop(first);
    let mut replacement = loop {
        let mut candidate = server.connect();
        candidate.send(b"GET /hello HTTP/1.1\r\n\r\n");
        let mut probe = [0u8; 1];
        if candidate
            .stream
            .read(&mut probe)
            .is_ok_and(|read| read == 1)
        {
            break candidate;
        }
        thread::sleep(Duration::from_millis(20));
    };
    // `probe` consumed the first response byte; the rest of that response follows.
    let mut rest = String::new();
    replacement.stream.read_line(&mut rest).unwrap();
    assert!(rest.starts_with("TTP/1.1 200"), "{rest:?}");
}

#[test]
fn idle_connection_is_closed_after_the_idle_timeout() {
    let server = TestServer::start(Config {
        idle_timeout: Duration::from_millis(200),
        ..config()
    });
    let mut client = server.connect();
    assert_eq!(client.get("/hello").status, 200);
    // Blocks until the server closes (bounded by `IO_TIMEOUT`).
    assert!(client.is_closed_by_server());
}

#[test]
fn partial_request_is_closed_after_the_request_timeout() {
    let server = TestServer::start(Config {
        request_timeout: Duration::from_millis(200),
        ..config()
    });
    let mut client = server.connect();
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 10\r\n\r\nabc");
    assert!(client.is_closed_by_server());
}

#[test]
fn trickling_bytes_does_not_extend_the_request_timeout() {
    let server = TestServer::start(Config {
        request_timeout: Duration::from_millis(300),
        ..config()
    });
    let mut client = server.connect();
    client.send(b"POST /echo HTTP/1.1\r\ncontent-length: 10000\r\n\r\n");
    // Keep sending a byte at a time, faster than the timeout, until the server gives up.
    let mut closed = false;
    for _ in 0..2000 {
        if client.stream.get_mut().write_all(b"x").is_err() {
            closed = true;
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    assert!(closed || client.is_closed_by_server());
}

#[test]
fn zero_drive_budget_is_refused_at_construction() {
    let result = Server::new(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        Config {
            drive_budget: 0,
            ..config()
        },
        server_memory(&TEST_LAYOUT),
        common::Routes,
    );
    assert!(matches!(
        result,
        Err(ServerError::Config(ConfigError::ZeroDriveBudget))
    ));
}

#[test]
fn request_limits_larger_than_the_receive_buffer_are_refused_at_construction() {
    let params = ServerParams {
        max_connections: 1,
        connection_scratch_bytes: 4096,
    };
    let result = Server::new(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        config(),
        server_memory(&params),
        common::Routes,
    );
    assert!(matches!(
        result,
        Err(ServerError::Config(
            ConfigError::RequestExceedsReceiveBuffer(_)
        ))
    ));
}

#[test]
fn closure_handler_serves_requests() {
    let server = TestServer::start_with(
        config(),
        &TEST_LAYOUT,
        handler_fn(|request, response| response.send_text(201, request.path())),
    );
    let reply = server.connect().get("/from-closure");
    assert_eq!(reply.status, 201);
    assert_eq!(reply.body, b"/from-closure");
}

#[test]
fn shutdown_stops_run_and_closes_connections() {
    let server = TestServer::start(config());
    let mut client = server.connect();
    assert_eq!(client.get("/hello").status, 200);
    drop(server); // Joins the thread: `run` returned Ok.
    assert!(client.is_closed_by_server());
}

// ---- Busy spin ----

fn busy_spin_config() -> Config {
    Config {
        idle_strategy: IdleStrategy::BusySpin,
        ..config()
    }
}

#[test]
fn busy_spin_serves_keep_alive_requests() {
    let server = TestServer::start(busy_spin_config());
    let mut client = server.connect();
    for round in 0..20 {
        let body = format!("round {round}");
        assert_eq!(client.post("/echo", body.as_bytes()).body, body.as_bytes());
    }
}

#[test]
fn busy_spin_serves_a_client_that_arrives_after_an_idle_spell() {
    let server = TestServer::start(busy_spin_config());
    // Longer than the 100 ms sweep tick, so the loop spins through several idle sweeps.
    thread::sleep(Duration::from_millis(250));
    assert_eq!(server.connect().get("/hello").status, 200);
}

#[test]
fn busy_spin_still_closes_idle_connections() {
    let server = TestServer::start(Config {
        idle_timeout: Duration::from_millis(200),
        ..busy_spin_config()
    });
    let mut client = server.connect();
    assert_eq!(client.get("/hello").status, 200);
    // Blocks until the server closes (bounded by `IO_TIMEOUT`).
    assert!(client.is_closed_by_server());
}

#[test]
fn busy_spin_stops_on_shutdown() {
    let server = TestServer::start(busy_spin_config());
    let mut client = server.connect();
    assert_eq!(client.get("/hello").status, 200);
    drop(server); // Joins the thread: `run` returned Ok.
    assert!(client.is_closed_by_server());
}
