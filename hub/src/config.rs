//! Command line flags and environment variables. A flag wins over the
//! matching variable. `--env-file` loads `KEY=VALUE` lines into the
//! environment first (variables already set win over the file), so a
//! service manager can keep the secrets in a file only the hub's user reads.

use clap::Parser;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser, Debug, Clone)]
#[command(
    name = "grav-sync-hub",
    version,
    about = "Server-sent events hub for Grav Sync",
    long_about = "Server-sent events hub for Grav Sync.\n\n\
        Browsers subscribe with GET /events?topic=<t>&token=<token>, PHP publishes with \
        POST /publish (Bearer publisher secret). Presence goes straight from browsers to \
        POST /presence. Everything is kept in memory: a restart drops replay buffers and \
        presence, and clients refetch their state.\n\n\
        Every option can also be set with the environment variable shown next to it."
)]
pub struct Config {
    /// Address to listen on for browsers and publishers.
    #[arg(long, env = "GRAV_SYNC_HUB_LISTEN", default_value = "127.0.0.1:3002")]
    pub listen: SocketAddr,

    /// Optional Unix socket for publishing (POST /publish, GET /stats, GET /healthz).
    #[arg(long, env = "GRAV_SYNC_HUB_SOCKET")]
    pub socket: Option<PathBuf>,

    /// Secret PHP sends as `Authorization: Bearer` when publishing. Required.
    #[arg(long, env = "GRAV_SYNC_HUB_PUBLISHER_SECRET", hide_env_values = true)]
    pub publisher_secret: String,

    /// Secret subscriber tokens are signed with (HMAC-SHA256). Required, and must differ from the publisher secret.
    #[arg(long, env = "GRAV_SYNC_HUB_SUBSCRIBER_SECRET", hide_env_values = true)]
    pub subscriber_secret: String,

    /// Origins allowed to subscribe and post presence from another origin, comma separated
    /// (`*` for any). Empty means same origin only.
    #[arg(long, env = "GRAV_SYNC_HUB_ALLOWED_ORIGINS", value_delimiter = ',')]
    pub allowed_origins: Vec<String>,

    /// Events kept per topic for Last-Event-ID replay.
    #[arg(long, env = "GRAV_SYNC_HUB_REPLAY_SIZE", default_value_t = 200)]
    pub replay_size: usize,

    /// Longest time an event stays replayable, in seconds.
    #[arg(long, env = "GRAV_SYNC_HUB_REPLAY_MAX_AGE", default_value_t = 600)]
    pub replay_max_age: u64,

    /// Seconds a presence entry lives without a refresh (a client may ask for 5 to 300).
    #[arg(long, env = "GRAV_SYNC_HUB_PRESENCE_TTL", default_value_t = 30)]
    pub presence_ttl: u64,

    /// Presence posts allowed per second for one holder (a signed-in user,
    /// or one guest token), over all of its client ids and topics.
    #[arg(long, env = "GRAV_SYNC_HUB_PRESENCE_RATE", default_value_t = 20)]
    pub presence_rate: u32,

    /// Presence entries one holder may keep at once, over all topics.
    #[arg(long, env = "GRAV_SYNC_HUB_PRESENCE_PER_HOLDER", default_value_t = 32)]
    pub presence_per_holder: usize,

    /// Presence entries one topic may keep at once.
    #[arg(long, env = "GRAV_SYNC_HUB_PRESENCE_PER_TOPIC", default_value_t = 1_000)]
    pub presence_per_topic: usize,

    /// Presence entries the whole hub may keep at once.
    #[arg(long, env = "GRAV_SYNC_HUB_PRESENCE_MAX", default_value_t = 20_000)]
    pub presence_max: usize,

    /// Seconds open streams get to finish on shutdown before the hub exits anyway.
    #[arg(long, env = "GRAV_SYNC_HUB_SHUTDOWN_GRACE", default_value_t = 5)]
    pub shutdown_grace: u64,

    /// Most event streams open at once.
    #[arg(long, env = "GRAV_SYNC_HUB_MAX_CONNECTIONS", default_value_t = 10_000)]
    pub max_connections: usize,

    /// Most topics one stream may subscribe to.
    #[arg(long, env = "GRAV_SYNC_HUB_MAX_TOPICS", default_value_t = 32)]
    pub max_topics: usize,

    /// Seconds between keepalive comments on idle streams (keep under 100 behind Cloudflare).
    #[arg(long, env = "GRAV_SYNC_HUB_KEEPALIVE", default_value_t = 20)]
    pub keepalive: u64,

    /// Largest publish or presence body, in bytes.
    #[arg(long, env = "GRAV_SYNC_HUB_MAX_BODY", default_value_t = 262_144)]
    pub max_body: usize,

    /// Worker threads. Default: the number of CPUs, at most 4. Fanning one
    /// event out to thousands of streams is cheaper on a few threads than on many.
    #[arg(long, env = "GRAV_SYNC_HUB_THREADS")]
    pub threads: Option<usize>,

    /// Reconnect delay browsers are told to use, in milliseconds.
    #[arg(long, env = "GRAV_SYNC_HUB_RETRY_MS", default_value_t = 2_000)]
    pub retry_ms: u64,

    /// PEM certificate to serve HTTPS directly (local development without a proxy).
    #[arg(long, env = "GRAV_SYNC_HUB_TLS_CERT", requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,

    /// PEM private key for --tls-cert.
    #[arg(long, env = "GRAV_SYNC_HUB_TLS_KEY", requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,

    /// error, warn, info, debug or trace.
    #[arg(long, env = "GRAV_SYNC_HUB_LOG_LEVEL", default_value = "info")]
    pub log_level: String,

    /// File of KEY=VALUE lines loaded into the environment before anything else.
    #[arg(long)]
    pub env_file: Option<PathBuf>,
}

impl Config {
    /// Checks clap can't express.
    pub fn validate(&self) -> Result<(), String> {
        if self.publisher_secret.len() < 16 || self.subscriber_secret.len() < 16 {
            return Err("publisher and subscriber secrets must each be at least 16 characters".into());
        }
        if self.publisher_secret == self.subscriber_secret {
            return Err("publisher and subscriber secrets must be different".into());
        }
        if self.replay_size == 0 {
            return Err("--replay-size must be at least 1".into());
        }
        if self.max_topics == 0 || self.max_connections == 0 {
            return Err("--max-topics and --max-connections must be at least 1".into());
        }
        if self.keepalive == 0 {
            return Err("--keepalive must be at least 1 second".into());
        }
        if self.presence_ttl == 0 {
            return Err("--presence-ttl must be at least 1 second".into());
        }
        if self.presence_rate == 0
            || self.presence_per_holder == 0
            || self.presence_per_topic == 0
            || self.presence_max == 0
        {
            return Err("--presence-rate, --presence-per-holder, --presence-per-topic and --presence-max must be at least 1".into());
        }
        Ok(())
    }

    pub fn worker_threads(&self) -> usize {
        self.threads
            .filter(|n| *n > 0)
            .unwrap_or_else(|| std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1).min(4))
    }

    pub fn replay_max_age(&self) -> Duration {
        Duration::from_secs(self.replay_max_age)
    }

    pub fn presence_ttl(&self) -> Duration {
        Duration::from_secs(self.presence_ttl)
    }

    pub fn presence_limits(&self) -> crate::hub::PresenceLimits {
        crate::hub::PresenceLimits {
            rate: self.presence_rate,
            per_holder: self.presence_per_holder,
            per_topic: self.presence_per_topic,
            total: self.presence_max,
        }
    }

    pub fn shutdown_grace(&self) -> Duration {
        Duration::from_secs(self.shutdown_grace)
    }

    pub fn keepalive(&self) -> Duration {
        Duration::from_secs(self.keepalive)
    }

    /// A config for tests and embedding, with every default and the given secrets.
    pub fn for_secrets(publisher: &str, subscriber: &str) -> Config {
        Config::parse_from([
            "grav-sync-hub",
            "--publisher-secret",
            publisher,
            "--subscriber-secret",
            subscriber,
        ])
    }
}

/// Load `--env-file` (if given) before clap reads the environment. Lines are
/// `KEY=VALUE`, blank lines and `#` comments are skipped, and a value may be
/// wrapped in single or double quotes. Variables already set are left alone.
pub fn load_env_file_from_args() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    while let Some(arg) = args.next() {
        if let Some(p) = arg.strip_prefix("--env-file=") {
            path = Some(p.to_string());
        } else if arg == "--env-file" {
            path = args.next();
        }
    }
    let Some(path) = path else { return Ok(()) };
    let text = std::fs::read_to_string(&path).map_err(|e| format!("cannot read env file {path}: {e}"))?;
    for (key, value) in parse_env_file(&text) {
        if std::env::var_os(&key).is_none() {
            // SAFETY: called from main before the runtime or any other thread starts.
            unsafe { std::env::set_var(key, value) };
        }
    }
    Ok(())
}

pub fn parse_env_file(text: &str) -> Vec<(String, String)> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(|l| {
            let l = l.strip_prefix("export ").unwrap_or(l);
            let (k, v) = l.split_once('=')?;
            let v = v.trim();
            let v = v
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
                .unwrap_or(v);
            Some((k.trim().to_string(), v.to_string()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_file_lines() {
        let parsed = parse_env_file("# c\n\nA=1\nexport B = \"two words\"\nC='x=y'\nbroken\n");
        assert_eq!(
            parsed,
            vec![("A".into(), "1".into()), ("B".into(), "two words".into()), ("C".into(), "x=y".into())]
        );
    }

    #[test]
    fn secrets_must_differ() {
        let c = Config::for_secrets("0123456789abcdef", "0123456789abcdef");
        assert!(c.validate().is_err());
        let c = Config::for_secrets("0123456789abcdef", "fedcba9876543210");
        assert!(c.validate().is_ok());
        let c = Config::for_secrets("short", "fedcba9876543210");
        assert!(c.validate().is_err());
    }
}
