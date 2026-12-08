//! `cpvd`: the cpv copy daemon. See the library documentation.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use cpvd::{Daemon, DaemonConfig, server};
use log::{error, info};
use simplelog::{ColorChoice, ConfigBuilder, LevelFilter, TermLogger, TerminalMode};

#[derive(Parser, Debug)]
#[command(version, about = "The cpv copy daemon: runs copy jobs for cpv clients.")]
struct Args {
    /// Directory for job history and state [default: ~/.cache/cpv]
    #[arg(long)]
    state_dir: Option<PathBuf>,

    /// Socket to listen on, unless systemd passes one [default: $XDG_RUNTIME_DIR/cpv/cpvd.sock]
    #[arg(long)]
    socket: Option<PathBuf>,

    /// Remove ended jobs this many days after they ended; 0 keeps them
    #[arg(long, default_value_t = 30)]
    max_age_days: u64,

    /// Log more (repeat for more still)
    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,

    /// Start every job paused (for tests)
    #[arg(long, hide = true)]
    start_paused: bool,
}

fn default_state_dir() -> Option<PathBuf> {
    let home = std::env::var_os("HOME").filter(|h| !h.is_empty())?;
    Some(PathBuf::from(home).join(".cache/cpv"))
}

fn default_socket() -> Option<PathBuf> {
    let run = std::env::var_os("XDG_RUNTIME_DIR").filter(|d| !d.is_empty())?;
    Some(PathBuf::from(run).join("cpv/cpvd.sock"))
}

fn main() -> ExitCode {
    let args = Args::parse();
    let level = match args.verbose {
        0 => LevelFilter::Info,
        1 => LevelFilter::Debug,
        _ => LevelFilter::Trace,
    };
    let mut log_config = ConfigBuilder::new();
    log_config.set_time_level(LevelFilter::Off);
    if args.verbose < 2 {
        // libxcp logs every file at info level; only -vv shows it.
        log_config.add_filter_allow_str("cpvd");
    }
    let log_config = log_config.build();
    let _ = TermLogger::init(level, log_config, TerminalMode::Stderr, ColorChoice::Never);

    match run(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> anyhow::Result<()> {
    let state_dir = args
        .state_dir
        .or_else(default_state_dir)
        .ok_or_else(|| anyhow::anyhow!("no --state-dir given and HOME is not set"))?;
    let listener = match server::activated_listener() {
        Some(l) => {
            info!("Listening on the socket passed by systemd");
            l
        }
        None => {
            let path = args.socket.or_else(default_socket).ok_or_else(|| {
                anyhow::anyhow!("no --socket given and XDG_RUNTIME_DIR is not set")
            })?;
            let l = server::bind(&path)
                .map_err(|e| anyhow::anyhow!("cannot listen on {}: {e}", path.display()))?;
            info!("Listening on {}", path.display());
            l
        }
    };
    let cfg = DaemonConfig {
        state_dir,
        max_age: (args.max_age_days > 0).then(|| Duration::from_secs(args.max_age_days * 86_400)),
        start_paused: args.start_paused,
    };
    info!("State in {}", cfg.state_dir.display());
    let daemon = Daemon::open(cfg)?;
    server::serve(daemon, listener);
    Ok(())
}
