//! What a refused transaction request answers, on either API: a [`RefusalKind`] for the
//! code, status and metrics, and the client's message, formatted on the stack.

use {
    crate::{
        jsonrpc::{INVALID_PARAMS, SERVER_BUSY},
        messages::TooManyPolicies,
        metrics::RequestResult,
    },
    std::fmt,
};

/// Longest error message kept; a longer one is cut. jet's longest, a decode error the plain
/// API wraps as `invalid parameters: ErrorObject { .. }`, is about 250 bytes.
const MESSAGE_BYTES: usize = 1024;

/// Why a transaction request was refused, as jet's `TransactionHandlerError` classes it:
/// what sets the JSON-RPC code, the HTTP status and the metrics. jet's
/// `SerializationFailed` cannot happen here, as the bytes sent are the bytes read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RefusalKind {
    /// Bad parameters or undecodable data, a missing tip, too many policies.
    InvalidParams,
    /// The transaction fails `sanitize` or is too large.
    InvalidTransaction,
    /// The client asked for preflight, which is not supported.
    PreflightNotSupported,
    /// The request link is full: the sender has not caught up.
    Busy,
}

impl RefusalKind {
    /// The JSON-RPC error code, as jet's `TransactionHandlerError` mapping.
    ///
    /// # Returns
    ///
    /// [`SERVER_BUSY`] for [`RefusalKind::Busy`], [`INVALID_PARAMS`] for the client's
    /// mistakes.
    pub(super) const fn code(self) -> i64 {
        match self {
            Self::Busy => SERVER_BUSY,
            Self::InvalidParams | Self::InvalidTransaction | Self::PreflightNotSupported => {
                INVALID_PARAMS
            }
        }
    }

    /// The HTTP status of a JSON-RPC refusal.
    ///
    /// # Returns
    ///
    /// `503` when busy; `200` otherwise, the error being in the JSON-RPC body.
    pub(super) const fn json_rpc_status(self) -> u16 {
        match self {
            Self::Busy => 503,
            _ => 200,
        }
    }

    /// The HTTP status of a plain-API refusal.
    ///
    /// # Returns
    ///
    /// `503` when busy; `400` otherwise, as jet answers every refusal.
    pub(super) const fn api_status(self) -> u16 {
        match self {
            Self::Busy => 503,
            _ => 400,
        }
    }

    /// The result for [`crate::metrics::ingress_request`].
    ///
    /// # Returns
    ///
    /// [`RequestResult::Busy`], [`RequestResult::ClientError`] otherwise.
    pub(super) const fn result(self) -> RequestResult {
        match self {
            Self::Busy => RequestResult::Busy,
            Self::InvalidParams | Self::InvalidTransaction | Self::PreflightNotSupported => {
                RequestResult::ClientError
            }
        }
    }
}

/// A refused transaction request: its kind and jet's message for it. It displays as the
/// message the client gets.
///
/// # Examples
///
/// ```ignore
/// let refusal = Refusal::new(RefusalKind::Busy, format_args!("{BUSY_MESSAGE}"));
/// let error: &dyn std::error::Error = &refusal;
/// assert_eq!(error.to_string(), BUSY_MESSAGE);
/// ```
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub(super) struct Refusal {
    /// Why.
    pub(super) kind: RefusalKind,
    /// The text the client gets.
    pub(super) message: Message,
}

impl Refusal {
    /// Builds a refusal, formatting its message on the stack.
    ///
    /// # Arguments
    ///
    /// * `kind` - Why.
    /// * `message` - The text the client gets.
    ///
    /// # Returns
    ///
    /// The refusal.
    pub(super) fn new(kind: RefusalKind, message: fmt::Arguments<'_>) -> Self {
        Self {
            kind,
            message: Message::new(message),
        }
    }
}

/// The refusal of more than [`crate::messages::MAX_FORWARDING_POLICIES`] policies.
///
/// # Arguments
///
/// * `count` - How many were sent.
///
/// # Returns
///
/// A [`RefusalKind::InvalidParams`].
pub(super) fn too_many_policies(count: usize) -> Refusal {
    Refusal::new(
        RefusalKind::InvalidParams,
        format_args!("invalid parameters: {}", TooManyPolicies { count }),
    )
}

/// An error message formatted on the stack, cut at [`MESSAGE_BYTES`] on a character boundary.
///
/// # Examples
///
/// ```ignore
/// let message = Message::new(format_args!("invalid transaction: {error}"));
/// jsonrpc::write_error(json, id, INVALID_PARAMS, message.as_str());
/// ```
pub(super) struct Message {
    bytes: [u8; MESSAGE_BYTES],
    /// Bytes of `bytes` written, from the start; always on a character boundary.
    len: usize,
}

impl Message {
    /// Formats a message.
    ///
    /// # Arguments
    ///
    /// * `text` - The message.
    ///
    /// # Returns
    ///
    /// The message, cut if longer than [`MESSAGE_BYTES`].
    pub(super) fn new(text: fmt::Arguments<'_>) -> Self {
        let mut message = Self {
            bytes: [0; MESSAGE_BYTES],
            len: 0,
        };
        // `write_str` below never fails: what does not fit is dropped.
        let _ = fmt::Write::write_fmt(&mut message, text);
        message
    }

    /// The message.
    ///
    /// # Returns
    ///
    /// The text written.
    pub(super) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("cut on a character boundary")
    }
}

impl fmt::Debug for Message {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), formatter)
    }
}

impl fmt::Display for Message {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl fmt::Write for Message {
    /// Appends as much of `text` as fits, ending on a character boundary.
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let mut take = text.len().min(MESSAGE_BYTES - self.len);
        while !text.is_char_boundary(take) {
            take -= 1;
        }
        self.bytes[self.len..self.len + take].copy_from_slice(&text.as_bytes()[..take]);
        self.len += take;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::ingress::SANITIZE_FAILED};

    #[test]
    fn message_keeps_what_fits_and_cuts_on_a_character_boundary() {
        let exact = "a".repeat(MESSAGE_BYTES);
        assert_eq!(Message::new(format_args!("{exact}")).as_str(), exact);

        let longer = format!("{exact}b");
        assert_eq!(Message::new(format_args!("{longer}")).as_str(), exact);

        // A two-byte character straddling the end is dropped whole.
        let straddling = format!("{}é", "a".repeat(MESSAGE_BYTES - 1));
        let message = Message::new(format_args!("{straddling}"));
        assert_eq!(message.as_str(), &straddling[..MESSAGE_BYTES - 1]);
    }

    #[test]
    fn a_refusal_is_an_error_displaying_its_message() {
        let refusal = Refusal::new(
            RefusalKind::InvalidTransaction,
            format_args!("invalid transaction: {SANITIZE_FAILED}"),
        );
        let error: &dyn std::error::Error = &refusal;
        assert_eq!(error.to_string(), "invalid transaction: sanitize failed");
        assert!(error.source().is_none());

        // A cut message displays as cut, as the client gets it.
        let long = "a".repeat(MESSAGE_BYTES + 1);
        let refusal = Refusal::new(RefusalKind::InvalidParams, format_args!("{long}"));
        assert_eq!(refusal.to_string(), long[..MESSAGE_BYTES]);
    }

    #[test]
    fn refusal_kinds_map_to_jets_codes_and_statuses() {
        assert_eq!(RefusalKind::Busy.code(), SERVER_BUSY);
        assert_eq!(RefusalKind::Busy.result(), RequestResult::Busy);
        assert_eq!(RefusalKind::Busy.json_rpc_status(), 503);
        assert_eq!(RefusalKind::Busy.api_status(), 503);
        for kind in [
            RefusalKind::InvalidParams,
            RefusalKind::InvalidTransaction,
            RefusalKind::PreflightNotSupported,
        ] {
            assert_eq!(kind.code(), INVALID_PARAMS);
            assert_eq!(kind.json_rpc_status(), 200);
            assert_eq!(kind.api_status(), 400);
            assert_eq!(kind.result(), RequestResult::ClientError);
        }
    }
}
