//! What the server hands a handler, and the handler trait.

use {
    crate::{
        request::Head,
        response::{ResponseWriter, Sent},
    },
    httparse::Header,
};

/// A request, borrowed from the connection's receive buffer for the duration of one
/// [`Handler::handle`] call.
///
/// Copy out whatever must outlive the call: the buffer is reused for the next request.
///
/// # Examples
///
/// ```ignore
/// fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
///     match (request.method(), request.path()) {
///         ("POST", "/send") => response.send(200, request.body()),
///         _ => response.send_text(404, "not found"),
///     }
/// }
/// ```
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    method: &'a str,
    target: &'a str,
    minor_version: u8,
    headers: &'a [Header<'a>],
    body: &'a [u8],
}

impl<'a> Request<'a> {
    /// Builds the request from a parsed head and its complete body.
    ///
    /// # Arguments
    ///
    /// * `head` - The parsed head.
    /// * `body` - Exactly `head.content_length` bytes.
    pub(crate) const fn new(head: &Head<'a, 'a>, body: &'a [u8]) -> Self {
        Self {
            method: head.method,
            target: head.target,
            minor_version: head.minor_version,
            headers: head.headers,
            body,
        }
    }

    /// The request method, such as `GET` or `POST`, exactly as the client wrote it.
    pub const fn method(&self) -> &'a str {
        self.method
    }

    /// The request target as sent: the path and, if present, `?query`.
    pub const fn target(&self) -> &'a str {
        self.target
    }

    /// The part of [`Request::target`] before `?`; not percent-decoded.
    pub fn path(&self) -> &'a str {
        self.target
            .split_once('?')
            .map_or(self.target, |(path, _query)| path)
    }

    /// The part of [`Request::target`] after the first `?`, if any; not percent-decoded.
    pub fn query(&self) -> Option<&'a str> {
        self.target.split_once('?').map(|(_path, query)| query)
    }

    /// The `y` of `HTTP/1.y`: 0 or 1.
    pub const fn minor_version(&self) -> u8 {
        self.minor_version
    }

    /// The first header called `name`, matched without regard to case.
    ///
    /// # Arguments
    ///
    /// * `name` - The header name, such as `"content-type"`.
    ///
    /// # Returns
    ///
    /// The value's bytes without surrounding spaces, or `None` if the header is absent.
    pub fn header(&self, name: &str) -> Option<&'a [u8]> {
        self.headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case(name))
            .map(|header| header.value.trim_ascii())
    }

    /// Every header in the order received, as `(name, value)`.
    pub fn headers(&self) -> impl Iterator<Item = (&'a str, &'a [u8])> + '_ {
        self.headers
            .iter()
            .map(|header| (header.name, header.value.trim_ascii()))
    }

    /// The complete body; empty when the request had no `Content-Length`.
    pub const fn body(&self) -> &'a [u8] {
        self.body
    }
}

/// Turns requests into responses.
///
/// The server calls it on its own thread, one request at a time, so a slow call delays every
/// other connection: do only quick work inside it. Wrap a closure with [`handler_fn`].
///
/// # Examples
///
/// ```ignore
/// struct Echo;
///
/// impl Handler for Echo {
///     fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
///         response.send(200, request.body())
///     }
/// }
/// ```
pub trait Handler {
    /// Answers one request by writing into `response`.
    ///
    /// # Arguments
    ///
    /// * `request` - The request, valid only for this call.
    /// * `response` - Where the response goes; finish it with [`ResponseWriter::send`].
    ///
    /// # Returns
    ///
    /// The [`Sent`] that [`ResponseWriter::send`] returned. A panic unwinds out of
    /// [`Server::run`](crate::Server::run) and stops the server.
    fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r>;
}

/// A [`Handler`] made from a closure by [`handler_fn`].
pub struct HandlerFn<F> {
    function: F,
}

/// Makes a [`Handler`] from a closure.
///
/// Passing the closure straight to this function lets the compiler infer its signature,
/// which it cannot do from the [`Handler`] bound alone.
///
/// # Arguments
///
/// * `function` - Called for every request, as [`Handler::handle`] is.
///
/// # Returns
///
/// A [`HandlerFn`] to give to [`Server::new`](crate::Server::new).
///
/// # Examples
///
/// ```ignore
/// let handler = handler_fn(|request, response| response.send_text(200, request.path()));
/// ```
pub const fn handler_fn<F>(function: F) -> HandlerFn<F>
where
    F: for<'r> FnMut(&Request<'_>, ResponseWriter<'r>) -> Sent<'r>,
{
    HandlerFn { function }
}

impl<F> Handler for HandlerFn<F>
where
    F: for<'r> FnMut(&Request<'_>, ResponseWriter<'r>) -> Sent<'r>,
{
    fn handle<'r>(&mut self, request: &Request<'_>, response: ResponseWriter<'r>) -> Sent<'r> {
        (self.function)(request, response)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::request::{Limits, MAX_HEADERS, parse_head},
        httparse::EMPTY_HEADER,
    };

    /// Runs `check` on the request parsed from `bytes` (head plus body).
    fn with_request(bytes: &[u8], check: impl FnOnce(&Request<'_>)) {
        let limits = Limits {
            max_head_bytes: 1024,
            max_body_bytes: 1024,
        };
        let mut headers = [EMPTY_HEADER; MAX_HEADERS];
        let head = parse_head(bytes, &mut headers, &limits).unwrap().unwrap();
        let body = &bytes[head.head_len..head.head_len + head.content_length];
        check(&Request::new(&head, body));
    }

    #[test]
    fn path_and_query_split_at_the_first_question_mark() {
        with_request(b"GET /a/b?x=1?y=2 HTTP/1.1\r\n\r\n", |request| {
            assert_eq!(request.path(), "/a/b");
            assert_eq!(request.query(), Some("x=1?y=2"));
            assert_eq!(request.target(), "/a/b?x=1?y=2");
        });
    }

    #[test]
    fn target_without_a_query_has_none() {
        with_request(b"GET /a HTTP/1.1\r\n\r\n", |request| {
            assert_eq!(request.path(), "/a");
            assert_eq!(request.query(), None);
        });
    }

    #[test]
    fn empty_query_after_a_question_mark_is_some_empty() {
        with_request(b"GET /a? HTTP/1.1\r\n\r\n", |request| {
            assert_eq!(request.query(), Some(""));
        });
    }

    #[test]
    fn header_lookup_ignores_case_and_trims_spaces() {
        with_request(
            b"GET / HTTP/1.1\r\nContent-Type:   text/x  \r\n\r\n",
            |request| {
                assert_eq!(request.header("content-type"), Some(&b"text/x"[..]));
                assert_eq!(request.header("CONTENT-TYPE"), Some(&b"text/x"[..]));
                assert_eq!(request.header("missing"), None);
            },
        );
    }

    #[test]
    fn first_of_repeated_headers_wins_and_headers_lists_all() {
        with_request(b"GET / HTTP/1.1\r\nA: 1\r\nA: 2\r\n\r\n", |request| {
            assert_eq!(request.header("a"), Some(&b"1"[..]));
            let all: Vec<_> = request.headers().collect();
            assert_eq!(all, vec![("A", &b"1"[..]), ("A", &b"2"[..])]);
        });
    }

    #[test]
    fn method_version_and_body_are_exposed() {
        with_request(
            b"POST /p HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc",
            |request| {
                assert_eq!(request.method(), "POST");
                assert_eq!(request.minor_version(), 1);
                assert_eq!(request.body(), b"abc");
            },
        );
    }

    #[test]
    fn closures_are_handlers() {
        let mut handler = handler_fn(|request, response| response.send_text(200, request.path()));
        with_request(b"GET /echo HTTP/1.1\r\n\r\n", |request| {
            let mut buffer = vec![0u8; 512];
            let sent = handler.handle(request, ResponseWriter::new(&mut buffer, true, true));
            let (start, end) = (sent.start(), sent.end());
            assert!(buffer[start..end].ends_with(b"/echo"));
        });
    }
}
