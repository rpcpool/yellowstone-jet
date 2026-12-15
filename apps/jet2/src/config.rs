//! jet2's configuration file: jet's sections, reused as they are, plus a `jet2` section
//! for the threads, links and jetz.
//!
//! jet's top-level config refuses unknown fields, so jet2 has its own top level. A jet config
//! works for jet2 unchanged. Of its `quic` section (the old TPU client's) only `tpu_port` is
//! read, which port of each leader to send to, forwards by default as in jet; `features`
//! and `program_id` are ignored.
//!
//! ```yaml
//! jet2:
//!   leader_window: 10        # distinct upcoming leaders kept connected
//!   tokio_worker_threads: 1  # threads for geyser, RPC, Shield and the trace drains
//!   request_slots: 1024      # transactions waiting between ingress and sender
//!   jetz:
//!     payload_slots: 4096    # transactions in flight inside jetz
//! ```

use {
    serde::{Deserialize, de::IgnoredAny},
    std::{net::SocketAddr, num::NonZeroUsize, path::PathBuf},
    yellowstone_jet::{
        config::{
            ConfigIdentity, ConfigLewisEvents, ConfigListenAdmin, ConfigListenSolanaLike,
            ConfigSendTransactionService, ConfigTracing, ConfigUpstream,
        },
        txn_trace_drain::HttpTxnTraceDrainConfig,
    },
    yellowstone_jet_tpu_client::config::TpuPortKind,
};

const fn default_true() -> bool {
    true
}

/// The whole configuration file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigJet2 {
    /// Log format.
    pub tracing: ConfigTracing,
    /// The identity jetz connects as, and the only one `setIdentity` may switch to.
    pub identity: ConfigIdentity,
    /// gRPC and RPC of the upstream node: slots, blockhashes, leader schedule.
    pub upstream: ConfigUpstream,
    /// The admin port: identity, minimum tip, `/health`, `/metrics`.
    pub listen_admin: ConfigListenAdmin,
    /// The transaction port: JSON-RPC `sendTransaction`, `/api/v1/transactions`,
    /// `/api/v1/send-via-tip`.
    pub listen_solana_like: ConfigListenSolanaLike,
    /// Fanout: how many upcoming leaders get each transaction, and extra destinations.
    #[serde(default)]
    pub send_transaction_service: Option<ConfigSendTransactionService>,
    /// Send per-transaction outcomes to Lewis.
    #[serde(default)]
    pub lewis_events: Option<ConfigLewisEvents>,
    /// Send per-transaction outcomes to an HTTP trace drain.
    #[serde(default)]
    pub http_txn_trace_drain: Option<HttpTxnTraceDrainConfig>,
    /// Apply Yellowstone Shield forwarding policies.
    #[serde(default = "default_true")]
    pub enable_yellowstone_shield: bool,
    /// Log the body of transactions refused as invalid.
    #[serde(default)]
    pub log_invalid_txn: bool,
    /// jet2's threads, links and jetz.
    #[serde(default)]
    pub jet2: ConfigThreads,
    /// jet's TPU client settings; jetz replaces that client, so only the port kind is read.
    #[serde(default)]
    pub quic: ConfigQuicPort,
    /// Ignored by jet too.
    #[serde(default, rename = "features")]
    pub _features: Option<IgnoredAny>,
    /// Unused by jet too.
    #[serde(default, rename = "program_id")]
    pub _program_id: Option<IgnoredAny>,
}

/// What jet2 reads of jet's `quic` section; every other field of it is ignored.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
pub struct ConfigQuicPort {
    /// Which TPU QUIC port of each leader transactions go to: `forwards` (jet's default)
    /// or `normal`.
    #[serde(default)]
    pub tpu_port: TpuPortKind,
}

/// The `jet2` section: sizes fixed at startup.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigThreads {
    /// Distinct upcoming leaders the sender keeps a connection to, the current one
    /// included. A leader's connection opens when it enters this window and closes when its
    /// round has passed.
    pub leader_window: u32,
    /// Transactions that may wait between the ingress and sender threads: a power of two.
    /// When all are waiting, requests are refused with "busy".
    pub request_slots: u32,
    /// Most clients the transaction port serves at once.
    pub max_http_connections: usize,
    /// Signatures the sender remembers to drop duplicates within a slot: a power of two, at
    /// least 4.
    pub dedup_capacity: u32,
    /// Trace records that may wait for the tokio forwarder: a power of two. Records beyond
    /// it are dropped and counted.
    pub trace_ring_depth: u32,
    /// Worker threads of the tokio runtime, which runs only jet's upstream code (geyser,
    /// RPC, Shield) and the trace drains. One is enough without a trace drain; with one under
    /// heavy load, a second keeps geyser's slot updates on time.
    pub tokio_worker_threads: NonZeroUsize,
    /// The QUIC client.
    pub jetz: ConfigJetz,
}

impl Default for ConfigThreads {
    fn default() -> Self {
        Self {
            leader_window: 10,
            request_slots: 1024,
            max_http_connections: 1024,
            dedup_capacity: 1 << 16,
            trace_ring_depth: 1 << 14,
            tokio_worker_threads: NonZeroUsize::MIN,
            jetz: ConfigJetz::default(),
        }
    }
}

/// The `jet2.jetz` section.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ConfigJetz {
    /// The local UDP address jetz binds; port 0 picks a free one.
    pub bind: SocketAddr,
    /// Transactions in flight inside jetz (sent, not yet acknowledged): a power of two. Each
    /// takes 4 KiB of locked memory.
    pub payload_slots: u32,
    /// Bytes of locked memory each connection's QUIC state may use: a power of two. 1 MiB
    /// covers an unstaked identity, 4 MiB the most a staked one is granted.
    pub conn_mem_bytes: u32,
    /// Back jetz's memory with 2 MiB huge pages when enough are reserved.
    pub huge_pages: bool,
    /// The `jetz` binary to run jetz's threads in; the one built with the `jetz` crate when
    /// absent.
    pub executable: Option<PathBuf>,
    /// Pin jetz's receive, QUIC and send threads to these CPUs.
    pub cpus: Option<ConfigJetzCpus>,
}

impl Default for ConfigJetz {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([0, 0, 0, 0], 0)),
            payload_slots: 4096,
            conn_mem_bytes: 4 << 20,
            huge_pages: false,
            executable: None,
            cpus: None,
        }
    }
}

/// CPUs for jetz's three threads.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigJetzCpus {
    pub net_rx: u32,
    pub quic: u32,
    pub net_tx: u32,
}

impl ConfigJet2 {
    /// Distinct extra destinations every transaction also goes to, from
    /// `send_transaction_service.extra_fanout`.
    pub fn extra_fanout(&self) -> &[solana_pubkey::Pubkey] {
        self.send_transaction_service
            .as_ref()
            .map_or(&[], |service| service.extra_fanout.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jet2_section_defaults_when_absent_and_overrides_field_by_field() {
        let section: ConfigThreads =
            serde_yaml::from_str("leader_window: 4\njetz:\n  payload_slots: 1024\n").unwrap();
        assert_eq!(section.leader_window, 4);
        assert_eq!(section.request_slots, 1024);
        assert_eq!(section.jetz.payload_slots, 1024);
        assert_eq!(section.jetz.conn_mem_bytes, 4 << 20);
    }

    #[test]
    fn tokio_worker_threads_defaults_to_one_and_refuses_zero() {
        let section: ConfigThreads = serde_yaml::from_str("leader_window: 10\n").unwrap();
        assert_eq!(section.tokio_worker_threads.get(), 1);
        let section: ConfigThreads = serde_yaml::from_str("tokio_worker_threads: 2\n").unwrap();
        assert_eq!(section.tokio_worker_threads.get(), 2);
        assert!(serde_yaml::from_str::<ConfigThreads>("tokio_worker_threads: 0\n").is_err());
    }

    #[test]
    fn unknown_jet2_fields_are_refused() {
        assert!(serde_yaml::from_str::<ConfigThreads>("nope: 1\n").is_err());
    }

    #[test]
    fn a_jet_config_loads_with_its_features_and_program_id_ignored() {
        // jet's sample config; its `prometheus` section is refused by jet too, so it is cut.
        let jet_config = include_str!("../../jet/config.yml");
        let jet_config = &jet_config[..jet_config.find("\nprometheus:").unwrap()];
        assert!(jet_config.contains("\nquic:") && jet_config.contains("\nfeatures:"));
        let config: ConfigJet2 = serde_yaml::from_str(&format!(
            "{jet_config}\nprogram_id: 11111111111111111111111111111111\n"
        ))
        .unwrap();
        assert_eq!(config.jet2.leader_window, 10);
        assert_eq!(config.quic.tpu_port, TpuPortKind::Forwards);
    }

    /// The minimal top level jet2 needs, then `extra`.
    fn minimal_config(extra: &str) -> ConfigJet2 {
        let jet_config = include_str!("../../jet/config.yml");
        let start = jet_config.find("\nsend_transaction_service:").unwrap();
        serde_yaml::from_str(&format!("{}\n{extra}", &jet_config[..start])).unwrap()
    }

    #[test]
    fn the_tpu_port_defaults_to_forwards_like_jet() {
        assert_eq!(minimal_config("").quic.tpu_port, TpuPortKind::Forwards);
        assert_eq!(
            minimal_config("quic:\n  connection_max_pools: 4\n")
                .quic
                .tpu_port,
            TpuPortKind::Forwards
        );
    }

    #[test]
    fn the_tpu_port_is_read_from_the_quic_section() {
        let config = minimal_config("quic:\n  tpu_port: normal\n  send_retry_count: 1\n");
        assert_eq!(config.quic.tpu_port, TpuPortKind::Normal);
        let bad = include_str!("../../jet/config.yml");
        let bad = &bad[..bad.find("\nsend_transaction_service:").unwrap()];
        assert!(
            serde_yaml::from_str::<ConfigJet2>(&format!("{bad}\nquic:\n  tpu_port: nope\n"))
                .is_err()
        );
    }

    #[test]
    fn unknown_top_level_fields_are_still_refused() {
        let jet_config = include_str!("../../jet/config.yml");
        let jet_config = &jet_config[..jet_config.find("\nprometheus:").unwrap()];
        assert!(serde_yaml::from_str::<ConfigJet2>(&format!("{jet_config}\nnope: 1\n")).is_err());
    }
}
