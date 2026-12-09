//! Requests per second a `jet_http` server sustains for `POST` requests with a fixed-size body.
//!
//! ```text
//! cargo bench -p yellowstone-jet-http --bench throughput
//! cargo bench -p yellowstone-jet-http --bench throughput -- --connections 128 --pipeline 8
//! cargo bench -p yellowstone-jet-http --bench throughput -- --connections 1 --idle spin
//! cargo bench -p yellowstone-jet-http --bench throughput -- --connections 1024 --rate 8000
//! ```
//!
//! One thread runs the server. Each connection gets its own client thread, which sends
//! `--pipeline` requests, reads that many responses, and repeats (a closed loop). The handler
//! checks the body length and answers `200 ok`, so the figure is the server's own cost.
//! Client and server share the machine and talk over loopback.
//!
//! With `--rate`, the clients send a fixed total of requests per second instead, spread
//! evenly over the connections, one request at a time on each. A request sent late because
//! the previous response was late counts its latency from when it was due (no coordinated
//! omission); one sent late only because its client thread woke late counts from its send.
//!
//! | Flag | Default | Meaning |
//! |---|---|---|
//! | `--connections` | 64 | Keep-alive connections, one client thread each |
//! | `--body-bytes` | 4096 | Request body size |
//! | `--pipeline` | 1 | Requests in flight per connection |
//! | `--warmup-secs` | 2 | Run time before measuring |
//! | `--duration-secs` | 10 | Measured run time |
//! | `--idle` | `sleep` | The server's idle strategy: `sleep` or `spin` |
//! | `--rate` | none | Total requests per second; needs `--pipeline 1` |
//! | `--server-core` | none | Pins the server thread to this CPU, and the clients off it and its SMT siblings |

use {
    jet_http::{Config, IdleStrategy, Server, ServerMemory, ServerParams, handler_fn},
    std::{
        error::Error,
        io::{self, Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
        thread,
        time::{Duration, Instant},
    },
};

/// Room for the request line and headers on top of the body in the server's receive buffer.
const HEAD_BYTES: usize = 4 * 1024;
/// Room for the `200 ok` response; far more than it needs.
const SEND_BYTES: usize = 4 * 1024;
/// The client's read buffer; holds many pipelined `200 ok` responses.
const CLIENT_READ_BYTES: usize = 64 * 1024;

/// The bench's settings, from the command line.
#[derive(Debug, Clone, Copy)]
struct BenchArgs {
    /// Keep-alive connections, one client thread each.
    connections: usize,
    /// Bytes in each request body.
    body_bytes: usize,
    /// Requests sent per connection before reading their responses.
    pipeline: usize,
    /// Run time before measuring starts.
    warmup: Duration,
    /// Measured run time.
    duration: Duration,
    /// What the server's loop does when it has no work.
    idle_strategy: IdleStrategy,
    /// Total requests per second over all connections; `None` sends as fast as answered.
    rate: Option<u64>,
    /// The CPU the server thread is pinned to; `None` leaves every thread unpinned.
    server_core: Option<usize>,
}

impl BenchArgs {
    /// Reads the flags in the module docs from the process arguments.
    ///
    /// # Returns
    ///
    /// The settings, with defaults for flags not given.
    ///
    /// # Errors
    ///
    /// Returns an error for a flag without a value, a count that is not a positive number,
    /// an `--idle` other than `sleep` or `spin`, `--rate` with a `--pipeline` above 1, or an
    /// unknown flag. `--bench`, which `cargo bench` passes, is ignored.
    fn parse() -> Result<Self, Box<dyn Error>> {
        let mut args = Self {
            connections: 64,
            body_bytes: 4096,
            pipeline: 1,
            warmup: Duration::from_secs(2),
            duration: Duration::from_secs(10),
            idle_strategy: IdleStrategy::Sleep,
            rate: None,
            server_core: None,
        };
        let mut words = std::env::args().skip(1);
        while let Some(flag) = words.next() {
            if flag == "--bench" {
                continue;
            }
            let value = words
                .next()
                .ok_or_else(|| format!("{flag} needs a value"))?;
            if flag == "--idle" {
                args.idle_strategy = match value.as_str() {
                    "sleep" => IdleStrategy::Sleep,
                    "spin" => IdleStrategy::BusySpin,
                    _ => return Err(format!("--idle takes sleep or spin, not {value}").into()),
                };
                continue;
            }
            // CPU 0 is a valid core, so this flag skips the positive-number check below.
            if flag == "--server-core" {
                args.server_core = Some(value.parse()?);
                continue;
            }
            let value: u64 = value.parse()?;
            if value == 0 {
                return Err(format!("{flag} must be positive").into());
            }
            match flag.as_str() {
                "--connections" => args.connections = usize::try_from(value)?,
                "--body-bytes" => args.body_bytes = usize::try_from(value)?,
                "--pipeline" => args.pipeline = usize::try_from(value)?,
                "--warmup-secs" => args.warmup = Duration::from_secs(value),
                "--duration-secs" => args.duration = Duration::from_secs(value),
                "--rate" => args.rate = Some(value),
                _ => return Err(format!("unknown flag {flag}").into()),
            }
        }
        if args.rate.is_some() && args.pipeline != 1 {
            return Err("--rate sends one request at a time: use --pipeline 1".into());
        }
        Ok(args)
    }
}

/// What every client thread shares with the main thread.
struct Shared {
    /// Set once warm-up ends: clients record latencies from then on.
    measuring: AtomicBool,
    /// Set when the run ends: clients stop after their current batch.
    stop: AtomicBool,
    /// Responses received by all clients since the start.
    completed: AtomicU64,
}

/// One connection's send schedule under `--rate`: a request is due every `interval`.
///
/// # Examples
///
/// ```ignore
/// let mut pacing = Pacing::new(start, interval);
/// let mut previous_done = Instant::now();
/// loop {
///     let latency_start = pacing.wait_for_slot(previous_done);
///     send_and_read();
///     previous_done = Instant::now();
///     record(previous_done - latency_start);
/// }
/// ```
struct Pacing {
    /// When the next request is due.
    next_slot: Instant,
    /// Time between two requests on this connection.
    interval: Duration,
}

impl Pacing {
    /// A schedule whose first request is due at `first_slot`.
    ///
    /// # Arguments
    ///
    /// * `first_slot` - When the first request is due.
    /// * `interval` - Time between two requests.
    ///
    /// # Returns
    ///
    /// The schedule.
    const fn new(first_slot: Instant, interval: Duration) -> Self {
        Self {
            next_slot: first_slot,
            interval,
        }
    }

    /// Sleeps until the next request is due, unless it is already late, and moves the
    /// schedule on by one interval.
    ///
    /// # Arguments
    ///
    /// * `previous_done` - When the previous response arrived.
    ///
    /// # Returns
    ///
    /// The instant this request's latency counts from: when it was due if the previous
    /// response arrived after that, so the server's delay is counted; otherwise the moment
    /// this call returns, so a late wake-up of the client thread is not.
    fn wait_for_slot(&mut self, previous_done: Instant) -> Instant {
        let slot = self.next_slot;
        self.next_slot += self.interval;
        if previous_done > slot {
            return slot;
        }
        let now = Instant::now();
        if now < slot {
            thread::sleep(slot - now);
        }
        Instant::now()
    }
}

/// Runs one client connection until `shared.stop`, sending batches of `pipeline` requests.
///
/// # Arguments
///
/// * `address` - The server.
/// * `request` - One full request, head and body.
/// * `pipeline` - Requests per batch.
/// * `pacing` - When each batch is due under `--rate`; `None` sends the next batch as soon
///   as the previous one is answered.
/// * `shared` - Run flags and the shared response counter.
///
/// # Returns
///
/// The latency of every batch sent while `shared.measuring` was set, in nanoseconds: from
/// its send (or when it was due, if the server held it up; see [`Pacing::wait_for_slot`])
/// to its last response.
///
/// # Panics
///
/// Panics if a socket call fails, the server closes the connection, or a response is not
/// `200`: any of these makes the figure meaningless.
fn run_client(
    address: SocketAddr,
    request: &[u8],
    pipeline: usize,
    mut pacing: Option<Pacing>,
    shared: &Shared,
) -> Vec<u64> {
    let mut stream = TcpStream::connect(address).expect("connect");
    stream.set_nodelay(true).expect("set TCP_NODELAY");
    let batch = request.repeat(pipeline);
    let mut reader = ResponseReader::new();
    let mut latencies = Vec::new();
    let mut previous_done = Instant::now();
    while !shared.stop.load(Ordering::Relaxed) {
        let started = match pacing.as_mut() {
            Some(pacing) => pacing.wait_for_slot(previous_done),
            None => Instant::now(),
        };
        stream.write_all(&batch).expect("send requests");
        for _ in 0..pipeline {
            let status = reader.next_status(&mut stream);
            assert_eq!(status, 200, "server answered {status}");
        }
        previous_done = Instant::now();
        let elapsed = previous_done - started;
        shared
            .completed
            .fetch_add(pipeline as u64, Ordering::Relaxed);
        if shared.measuring.load(Ordering::Relaxed) {
            latencies.push(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX));
        }
    }
    latencies
}

/// Reads HTTP/1.1 responses with a `content-length` body off one keep-alive stream.
struct ResponseReader {
    /// Bytes received and not yet consumed start at `start` and end at `end`.
    buffer: Box<[u8]>,
    start: usize,
    end: usize,
}

impl ResponseReader {
    fn new() -> Self {
        Self {
            buffer: vec![0; CLIENT_READ_BYTES].into_boxed_slice(),
            start: 0,
            end: 0,
        }
    }

    /// Reads the next whole response and consumes it.
    ///
    /// # Arguments
    ///
    /// * `stream` - The connection; read only when the buffer lacks a whole response.
    ///
    /// # Returns
    ///
    /// The response's status code.
    ///
    /// # Panics
    ///
    /// Panics on a read error, end of stream, or a response that cannot be parsed or does
    /// not fit [`CLIENT_READ_BYTES`].
    fn next_status(&mut self, stream: &mut TcpStream) -> u16 {
        loop {
            if let Some((status, length)) = parse_response(&self.buffer[self.start..self.end]) {
                self.start += length;
                return status;
            }
            // Move the partial response to the front so the read has room after it.
            self.buffer.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
            assert!(self.end < self.buffer.len(), "response larger than buffer");
            let read = stream.read(&mut self.buffer[self.end..]).expect("read");
            assert!(read > 0, "server closed the connection");
            self.end += read;
        }
    }
}

/// Parses one response at the start of `bytes`.
///
/// # Arguments
///
/// * `bytes` - Received bytes, starting at a response's status line.
///
/// # Returns
///
/// The status code and the response's total length, head and body, or `None` if `bytes`
/// does not yet hold the whole response.
///
/// # Panics
///
/// Panics if the head is malformed or has no `content-length`.
fn parse_response(bytes: &[u8]) -> Option<(u16, usize)> {
    let head_end = bytes.windows(4).position(|window| window == b"\r\n\r\n")? + 4;
    let head = std::str::from_utf8(&bytes[..head_end]).expect("response head is not UTF-8");
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse().ok())
        .expect("malformed status line");
    let body_bytes: usize = lines
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().expect("bad content-length"))
        })
        .expect("response without content-length");
    let length = head_end + body_bytes;
    (bytes.len() >= length).then_some((status, length))
}

/// Pins the calling thread to `cores`.
///
/// # Arguments
///
/// * `cores` - CPU numbers the thread may run on; must not be empty.
///
/// # Errors
///
/// [`io::ErrorKind::InvalidInput`] for a core at or past `CPU_SETSIZE`; otherwise the OS
/// error from `sched_setaffinity`, such as a core outside this process's allowed set.
fn pin_current_thread(cores: &[usize]) -> io::Result<()> {
    // SAFETY: `cpu_set_t` is a plain bitmask; all zeros is the empty set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let set_size = usize::try_from(libc::CPU_SETSIZE).unwrap_or(0);
    for &core in cores {
        if core >= set_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("CPU {core} is past CPU_SETSIZE ({set_size})"),
            ));
        }
        // SAFETY: `core` is below `CPU_SETSIZE`, so the bit lies inside `set`.
        unsafe { libc::CPU_SET(core, &mut set) };
    }
    // SAFETY: `set` is a valid `cpu_set_t` of the size passed; pid 0 is the calling thread.
    let result = unsafe {
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &raw const set)
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// The CPUs this process may run on.
///
/// # Returns
///
/// The CPU numbers, ascending.
///
/// # Errors
///
/// The OS error from `sched_getaffinity`.
fn allowed_cores() -> io::Result<Vec<usize>> {
    // SAFETY: `cpu_set_t` is a plain bitmask; all zeros is the empty set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: `set` is a valid `cpu_set_t` of the size passed; pid 0 is the calling thread.
    let result =
        unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &raw mut set) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    // `CPU_SETSIZE` is the number of CPUs a `cpu_set_t` can hold.
    let set_size = usize::try_from(libc::CPU_SETSIZE).unwrap_or(0);
    Ok((0..set_size)
        // SAFETY: `core` is below `CPU_SETSIZE`, so the bit lies inside `set`.
        .filter(|&core| unsafe { libc::CPU_ISSET(core, &set) })
        .collect())
}

/// The CPUs sharing a physical core with `core`, `core` included, from sysfs.
///
/// # Arguments
///
/// * `core` - A CPU number.
///
/// # Returns
///
/// The sibling CPU numbers; just `core` when SMT is off.
///
/// # Errors
///
/// Returns an error if the sysfs list cannot be read or parsed.
fn smt_siblings(core: usize) -> Result<Vec<usize>, Box<dyn Error>> {
    let list = std::fs::read_to_string(format!(
        "/sys/devices/system/cpu/cpu{core}/topology/thread_siblings_list"
    ))?;
    // The list reads like `2,26` or `2-3`.
    let mut siblings = Vec::new();
    for part in list.trim().split(',') {
        match part.split_once('-') {
            Some((first, last)) => siblings.extend(first.parse::<usize>()?..=last.parse()?),
            None => siblings.push(part.parse()?),
        }
    }
    Ok(siblings)
}

/// Returns the `quantile` (0 to 1) of sorted `values`, or 0 when there are none.
fn quantile(sorted: &[u64], quantile: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let index = ((sorted.len() - 1) as f64 * quantile).round() as usize;
    sorted[index]
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = BenchArgs::parse()?;

    // Size each connection to hold one request and one `200 ok`; a pipelined batch beyond
    // that waits in the socket.
    let params = ServerParams {
        max_connections: args.connections,
        connection_scratch_bytes: 2 * (HEAD_BYTES + args.body_bytes).max(SEND_BYTES),
    };
    let config = Config {
        max_head_bytes: HEAD_BYTES,
        max_body_bytes: params.receive_bytes() - HEAD_BYTES,
        idle_strategy: args.idle_strategy,
        ..Config::default()
    };
    let footprint = params.footprint()?;
    let mut allocation = vec![0u8; footprint + ServerParams::ALIGNMENT];
    let offset = allocation.as_ptr().align_offset(ServerParams::ALIGNMENT);
    let memory = ServerMemory::format(&mut allocation[offset..offset + footprint], &params)?;

    let expected_body_bytes = args.body_bytes;
    let handler = handler_fn(move |request, response| {
        if request.body().len() == expected_body_bytes {
            response.send_text(200, "ok")
        } else {
            response.send_text(400, "wrong body length")
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    let server = Server::new(listener, config, memory, handler)?;
    let shutdown = server.shutdown_handle();

    let mut request = format!(
        "POST /bench HTTP/1.1\r\nhost: bench\r\ncontent-type: application/octet-stream\r\n\
         content-length: {}\r\n\r\n",
        args.body_bytes
    )
    .into_bytes();
    request.extend(std::iter::repeat_n(b'x', args.body_bytes));

    let shared = Arc::new(Shared {
        measuring: AtomicBool::new(false),
        stop: AtomicBool::new(false),
        completed: AtomicU64::new(0),
    });

    // The clients run on every allowed CPU except the server's physical core.
    let client_cores = match args.server_core {
        Some(server_core) => {
            let siblings = smt_siblings(server_core)
                .map_err(|error| format!("no CPU {server_core} in sysfs: {error}"))?;
            let cores: Vec<usize> = allowed_cores()?
                .into_iter()
                .filter(|core| !siblings.contains(core))
                .collect();
            println!("server pinned to CPU {server_core}; clients kept off CPUs {siblings:?}");
            Some(cores)
        }
        None => None,
    };

    let rate_text = args.rate.map_or_else(
        || "as fast as answered".to_owned(),
        |rate| format!("{rate} req/s"),
    );
    println!(
        "jet-http throughput: {} connections, pipeline {}, {rate_text}, {} B bodies, idle {:?}, {} s warm-up, {} s measured",
        args.connections,
        args.pipeline,
        args.body_bytes,
        args.idle_strategy,
        args.warmup.as_secs(),
        args.duration.as_secs()
    );

    let (measured, elapsed, mut latencies) = thread::scope(|scope| {
        let serving = scope.spawn(move || {
            if let Some(server_core) = args.server_core {
                pin_current_thread(&[server_core]).expect("pin the server thread");
            }
            server.run()
        });
        // Every connection sends once per `interval`; their first slots are spread over one
        // interval so the total arrives evenly. The first slot waits for the connects.
        let schedule_start = Instant::now() + Duration::from_secs(1);
        #[allow(clippy::cast_precision_loss)]
        let interval = args
            .rate
            .map(|rate| Duration::from_secs_f64(args.connections as f64 / rate as f64));
        let clients: Vec<_> = (0..args.connections)
            .map(|connection_index| {
                let shared = Arc::clone(&shared);
                let request = &request;
                #[allow(clippy::cast_precision_loss)]
                let pacing = interval.map(|interval| {
                    let offset =
                        interval.mul_f64(connection_index as f64 / args.connections as f64);
                    Pacing::new(schedule_start + offset, interval)
                });
                let client_cores = client_cores.as_deref();
                scope.spawn(move || {
                    if let Some(cores) = client_cores {
                        pin_current_thread(cores).expect("pin a client thread");
                    }
                    run_client(address, request, args.pipeline, pacing, &shared)
                })
            })
            .collect();

        thread::sleep(args.warmup);
        let completed_before = shared.completed.load(Ordering::Relaxed);
        let started = Instant::now();
        shared.measuring.store(true, Ordering::Relaxed);
        thread::sleep(args.duration);
        let completed_after = shared.completed.load(Ordering::Relaxed);
        let elapsed = started.elapsed();
        shared.stop.store(true, Ordering::Relaxed);

        let mut latencies = Vec::new();
        for client in clients {
            latencies.extend(client.join().expect("client thread panicked"));
        }
        shutdown.shutdown();
        serving
            .join()
            .expect("server thread panicked")
            .expect("server failed");
        (completed_after - completed_before, elapsed, latencies)
    });

    latencies.sort_unstable();
    let seconds = elapsed.as_secs_f64();
    #[allow(clippy::cast_precision_loss)]
    let requests_per_second = measured as f64 / seconds;
    #[allow(clippy::cast_precision_loss)]
    let body_mib_per_second = requests_per_second * args.body_bytes as f64 / (1024.0 * 1024.0);
    let micros = |nanos: u64| nanos as f64 / 1000.0;
    println!("requests:     {measured} in {seconds:.2} s");
    println!(
        "throughput:   {requests_per_second:.0} req/s ({body_mib_per_second:.0} MiB/s of body)"
    );
    println!(
        "latency per batch (µs): p50 {:.1}  p90 {:.1}  p99 {:.1}  p99.9 {:.1}  max {:.1}",
        micros(quantile(&latencies, 0.50)),
        micros(quantile(&latencies, 0.90)),
        micros(quantile(&latencies, 0.99)),
        micros(quantile(&latencies, 0.999)),
        micros(latencies.last().copied().unwrap_or(0)),
    );
    Ok(())
}
