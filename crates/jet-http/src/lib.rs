//! A single-threaded HTTP/1.1 server on `mio`, over plain TCP or TLS (`rustls`), that runs in
//! memory its caller provides.
//!
//! One thread runs an event loop that accepts clients, parses requests and calls your
//! [`Handler`]. The crate says how much memory a server needs and lays its state out inside
//! a region you hand it; it never decides where that memory comes from. Serving then
//! allocates nothing.
//!
//! ```
//! use {
//!     jet_http::{Config, Server, ServerLayout, ServerMemory, handler_fn},
//!     std::{io::{Read, Write}, net::{TcpListener, TcpStream}},
//! };
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // 1. Size the memory from the layout's arguments.
//! let layout = ServerLayout::default();
//! let footprint = layout.footprint()?;
//!
//! // 2. Reserve it, aligned, from wherever the program keeps memory (here, a `Vec`).
//! let mut slab = vec![0u8; footprint + ServerLayout::ALIGN];
//! let offset = slab.as_ptr().align_offset(ServerLayout::ALIGN);
//! let region = &mut slab[offset..offset + footprint];
//!
//! // 3. Bind the listening socket yourself, with whatever options the program needs.
//! let listener = TcpListener::bind("127.0.0.1:0")?;
//! let address = listener.local_addr()?;
//!
//! // 4. Format the memory for the server, and serve.
//! let memory = ServerMemory::format(region, &layout)?;
//! let handler = handler_fn(|request, response| response.send_text(200, request.path()));
//! let server = Server::new(listener, Config::default(), memory, handler)?;
//! let shutdown = server.shutdown_handle();
//!
//! std::thread::scope(|scope| {
//!     let thread = scope.spawn(move || server.run());
//!
//!     let mut client = TcpStream::connect(address)?;
//!     client.write_all(b"GET /hello HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")?;
//!     let mut reply = String::new();
//!     client.read_to_string(&mut reply)?;
//!     assert!(reply.starts_with("HTTP/1.1 200 OK\r\n"));
//!     assert!(reply.ends_with("/hello"));
//!
//!     shutdown.shutdown();
//!     thread.join().expect("server thread panicked")?;
//!     Ok(())
//! })
//! # }
//! ```
//!
//! # Which call to use
//!
//! | Goal | Call |
//! |---|---|
//! | Size the memory | [`ServerLayout::footprint`], aligned to [`ServerLayout::ALIGN`] |
//! | Lay the server out in a region | [`ServerMemory::format`]`(region, &layout)` |
//! | Serve plain TCP | [`Server::new`]`(listener, `[`Config::default`]`(), memory, handler)` |
//! | Serve TLS | the same, with [`Config::tls`] set to a `rustls::ServerConfig` |
//! | Write a handler as a closure | [`handler_fn`]`(\|request, response\| response.send(200, body))` |
//! | Learn the port after binding port 0 | `listener.local_addr()`, before [`Server::new`] |
//! | Stop from another thread | [`Server::shutdown_handle`], then [`ShutdownHandle::shutdown`] |
//!
//! # Contract
//!
//! - **Memory: reserve exactly [`ServerLayout::footprint`] bytes or more, starting at a
//!   multiple of [`ServerLayout::ALIGN`],** and keep the region alive as long as the server.
//!   It need not be zeroed.
//! - **Every connection owns `connection_scratch_bytes` (32 KiB by default)**: half to
//!   receive, half to send. [`Config::max_head_bytes`]` + `[`Config::max_body_bytes`] must
//!   fit [`ServerLayout::receive_bytes`]; [`Server::new`] checks it.
//! - **A response must fit [`ServerLayout::send_bytes`].** One that does not is replaced by
//!   `500 response too large for the send buffer`; [`ResponseWriter::body_capacity`] says
//!   how much room is left.
//! - **The handler blocks the loop.** It runs on the event-loop thread, one request at a time.
//!   Hand slow work to another thread and keep the handler quick.
//! - **Connections take turns.** Each gets [`Config::drive_budget`] steps (a read, or a
//!   request answered) per turn, so one busy client cannot starve the others.
//! - **At most [`ServerLayout::max_connections`] clients** (1024 by default). Clients beyond
//!   that are closed at once, without a response.
//! - **Only `Content-Length` bodies.** A request with `Transfer-Encoding` is answered `501`.
//!   HTTP/1.1 keep-alive and pipelining work; HTTP/2 does not.
//! - **Refused requests close the connection.** A malformed request, an oversized head or
//!   body, or an unsupported `Expect` gets one error response (`400`, `431`, `413`, `417`,
//!   `501`) and the connection is closed. The server does not drain the request first, so a
//!   client still sending a large body may see a reset before it reads the response.
//! - **Timeouts do not stretch.** [`Config::request_timeout`] counts from a request's first
//!   byte to the last byte of its response; slow progress does not extend it.
//! - **TLS allocates inside `rustls`,** for each session; plain TCP does not allocate. TLS
//!   also needs a crypto provider: build the `rustls::ServerConfig` with the one your program
//!   uses.

mod carve;
mod config;
mod connection;
mod driver;
mod error;
mod handler;
mod memory;
mod request;
mod response;
mod server;
mod transport;

pub use {
    config::Config,
    error::{
        ConfigError, FormatError, LayoutError, RegionTooSmall, RequestExceedsReceiveBuffer,
        ServerError,
    },
    handler::{Handler, HandlerFn, Request, handler_fn},
    memory::{
        MAX_CONNECTION_SCRATCH_BYTES, MAX_CONNECTIONS, MIN_CONNECTION_SCRATCH_BYTES, ServerLayout,
        ServerMemory,
    },
    response::{ResponseWriter, Sent},
    server::{Server, ShutdownHandle},
};
