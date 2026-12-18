/*
 * Copyright © 2018, Steve Smith <tarkasteve@gmail.com>
 *
 * This program is free software: you can redistribute it and/or
 * modify it under the terms of the GNU General Public License version
 * 3 as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

use clap::{ArgAction, Args, Parser, Subcommand, ValueEnum};

use libxcp::config::{Backup, Config, Conflict, Reflink};
use log::LevelFilter;
use unbytify::unbytify;

use libxcp::drivers::Drivers;
use libxcp::errors::Result;

#[derive(Clone, Debug, Parser)]
#[command(
    name = "xcp",
    about = "A (partial) clone of the Unix `cp` command with progress and pluggable drivers.",
    version,
    args_conflicts_with_subcommands = true,
    after_help = "A source named like a subcommand (e.g. `start`) must be written as `./start` for a plain copy.",
)]
pub struct Opts {
    /// Daemon subcommand; without one, an in-process copy of PATHS.
    #[command(subcommand)]
    pub command: Option<Command>,

    /// Verbosity.
    ///
    /// Can be specified multiple times to increase logging.
    #[arg(short, long, action = ArgAction::Count, global = true)]
    pub verbose: u8,

    /// Copy directories recursively
    #[arg(short, long)]
    pub recursive: bool,

    /// Dereference symlinks in source
    ///
    /// Follow symlinks, possibly recursively, when copying source
    /// files.
    #[arg(short = 'L', long)]
    pub dereference: bool,

    /// Number of parallel workers.
    ///
    /// Default is 4; if the value is negative or 0 it uses the number
    /// of logical CPUs.
    #[arg(short, long, default_value = "4")]
    pub workers: usize,

    /// Block size for operations.
    ///
    /// Accepts standard size modifiers like "M" and "GB". Actual
    /// usage internally depends on the driver.
    #[arg(long,  default_value = "1MB", value_parser=unbytify)]
    pub block_size: u64,

    /// Do not overwrite an existing file
    #[arg(short, long)]
    pub no_clobber: bool,

    /// Force (compatability only)
    ///
    /// Overwrite files; this is the default behaviour, this flag is
    /// for compatibility with `cp` only. See `--no-clobber` for the
    /// inverse flag. Using this in conjunction with `--no-clobber`
    /// will cause an error.
    #[arg(short = 'f', long = "force")]
    pub force: bool,

    /// Use .gitignore if present.
    ///
    /// NOTE: This is fairly basic at the moment, and only honours a
    /// .gitignore in the directory root for directory copies; global
    /// or sub-directory ignores are skipped.
    #[arg(long)]
    pub gitignore: bool,

    /// Expand file patterns.
    ///
    /// Glob (expand) filename patterns natively (note; the shell may still do its own expansion first)
    #[arg(short, long)]
    pub glob: bool,

    /// Disable progress bar.
    #[arg(long, global = true)]
    pub no_progress: bool,

    /// Do not copy the file permissions.
    #[arg(long)]
    pub no_perms: bool,

    /// Do not copy the file timestamps.
    #[arg(long)]
    pub no_timestamps: bool,

    /// Copy ownership.
    ///
    /// Whether to copy ownship (user/group).  This option requires
    /// root permissions or appropriate capabilities; if the attempt
    /// to copy ownership fails a warning is issued but the operation
    /// continues.
    #[arg(short, long)]
    pub ownership: bool,

    /// Driver to use, defaults to 'file-parallel'.
    ///
    /// Currently there are 2; the default "parfile", which
    /// parallelises copies across workers at the file level, and an
    /// experimental "parblock" driver, which parellelises at the
    /// block level. See also '--block-size'.
    #[arg(long, default_value = "parfile")]
    pub driver: Drivers,

    /// Progress display style.
    ///
    /// 'a' is compact, 'b' minimal, 'c' detailed, 'd' adds a separate
    /// progress bar, and 'full' fills the terminal.
    #[arg(long, value_enum, default_value = "a", global = true)]
    pub style: crate::graph::GraphStyle,

    /// Use the classic single-line progress bar.
    #[arg(long, global = true)]
    pub classic: bool,

    /// Target should not be a directory.
    ///
    /// Analogous to cp's no-target-directory. Expected behavior is that when
    /// copying a directory to another directory, instead of creating a sub-folder
    /// in target, overwrite target.
    #[arg(short = 'T', long)]
    pub no_target_directory: bool,

    /// Copy into a subdirectory of the target
    #[arg(long)]
    pub target_directory: Option<String>,

    /// Sync each file to disk after writing.
    #[arg(long)]
    pub fsync: bool,

    /// Reflink options.
    ///
    /// Whether and how to use reflinks. 'auto' (the default) will
    /// attempt to reflink and fallback to a copy if it is not
    /// possible, 'always' will return an error if it cannot reflink,
    /// and 'never' will always perform a full data copy.
    ///
    /// Note: when using Linux accelerated copy operations (the
    /// default when available) the kernel may choose to reflink
    /// rather than perform a fully copy regardless of this setting.
    #[arg(long, default_value = "auto")]
    pub reflink: Reflink,

    /// Backup options
    ///
    /// Whether to create backups of overwritten files. Current
    /// options are 'none'/'off', or 'numbered', or 'auto'. Numbered
    /// backups follow the semantics of `cp` numbered backups
    /// (e.g. `file.txt.~123~`). 'auto' will only create a numbered
    /// backup if a previous backups exists. Default is 'none'.
    #[arg(long, default_value = "none")]
    pub backup: Backup,

    /// Path list.
    ///
    /// Source and destination files, or multiple source(s) to a directory.
    pub paths: Vec<String>,
}

/// Subcommands that talk to the copy daemon `cpvd` over its socket. The daemon owns the jobs,
/// so they keep running when this program exits.
#[derive(Clone, Debug, Subcommand)]
pub enum Command {
    /// Queue a copy (or, with --move, move) job in the daemon, print its id and return at once.
    Start(StartArgs),
    /// List the daemon's jobs: running, queued and interrupted ones, or all with --all.
    Jobs {
        /// Also list ended jobs whose history is kept.
        #[arg(long)]
        all: bool,
        /// Print the job summaries as JSON.
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        conn: ConnArgs,
    },
    /// Show a job's progress from its start, then follow it live. Detaching (q or Ctrl-C) leaves
    /// the job running.
    Attach {
        /// Job id (YYYYMMDD-NNNN); the newest running job if not given.
        id: Option<String>,
        #[command(flatten)]
        conn: ConnArgs,
    },
    /// Pause a running job.
    Pause(JobArgs),
    /// Resume a paused job, or queue an interrupted one again.
    Resume(JobArgs),
    /// Cancel a job; files already copied stay.
    Cancel(JobArgs),
    /// Drop an ended job and its history.
    Forget(JobArgs),
}

/// Where the daemon listens.
#[derive(Clone, Debug, Args)]
pub struct ConnArgs {
    /// The daemon's socket [default: $XDG_RUNTIME_DIR/cpv/cpvd.sock]
    #[arg(long)]
    pub socket: Option<std::path::PathBuf>,
}

/// A subcommand that acts on one job.
#[derive(Clone, Debug, Args)]
pub struct JobArgs {
    /// Job id (YYYYMMDD-NNNN).
    pub id: String,
    #[command(flatten)]
    pub conn: ConnArgs,
}

#[derive(Clone, Debug, Args)]
pub struct StartArgs {
    /// Move instead of copy: rename on the same filesystem, else copy and delete the sources
    /// once the whole copy succeeded.
    #[arg(long = "move")]
    pub move_: bool,

    /// With --move: how each copied file is checked before its source is deleted.
    #[arg(long, value_enum, default_value = "size", requires = "move_")]
    pub verify: VerifyArg,

    /// What to do when a destination file exists.
    #[arg(long, value_enum, default_value = "skip")]
    pub conflict: ConflictArg,

    /// Whether to reflink, as for the in-process copy.
    #[arg(long, value_enum, default_value = "auto")]
    pub reflink: ReflinkArg,

    /// Sync each file to disk after writing.
    #[arg(long)]
    pub fsync: bool,

    /// Copy driver.
    #[arg(long, value_enum, default_value = "parfile")]
    pub driver: DriverArg,

    /// Who starts the job, shown by `jobs` (for example "nautilus").
    #[arg(long, default_value = "cli")]
    pub origin: String,

    /// Print the job id as JSON: {"job":"YYYYMMDD-NNNN"}.
    #[arg(long, conflicts_with = "wait")]
    pub json: bool,

    /// Attach to the job instead of returning at once.
    #[arg(long)]
    pub wait: bool,

    #[command(flatten)]
    pub conn: ConnArgs,

    /// Source(s) and destination; several sources need a destination directory.
    #[arg(required = true, num_args = 2..)]
    pub paths: Vec<std::path::PathBuf>,
}

/// `start --conflict`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ConflictArg {
    /// Leave the existing file (the default; non-destructive).
    Skip,
    /// Skip when size and mtime match the source, else overwrite.
    SkipIdentical,
    Overwrite,
    /// Rename the existing file out of the way first.
    Backup,
    /// Stop the job at the first existing file.
    Abort,
}

/// `start --reflink`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ReflinkArg {
    Auto,
    Always,
    Never,
}

/// `start --verify`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum VerifyArg {
    /// Same type and size (the default).
    Size,
    /// Also read both files again and compare them byte for byte.
    Contents,
}

/// `start --driver`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum DriverArg {
    Parfile,
    Parblock,
}

impl Opts {
    pub fn from_args() -> Result<Opts> {
        Ok(Opts::parse())
    }

    pub fn log_level(&self) -> LevelFilter {
        match self.verbose {
            0 => LevelFilter::Warn,
            1 => LevelFilter::Info,
            2 => LevelFilter::Debug,
            _ => LevelFilter::Trace,
        }
    }
}

impl From<&Opts> for Config {
    fn from(opts: &Opts) -> Self {
        Config {
            workers: if opts.workers == 0 {
                num_cpus::get()
            } else {
                opts.workers
            },
            block_size: if opts.no_progress {
                usize::MAX as u64
            } else {
                opts.block_size
            },
            gitignore: opts.gitignore,
            conflict: if opts.no_clobber {
                Conflict::Abort
            } else {
                Conflict::Overwrite
            },
            no_perms: opts.no_perms,
            no_timestamps: opts.no_timestamps,
            ownership: opts.ownership,
            dereference: opts.dereference,
            no_target_directory: opts.no_target_directory,
            fsync: opts.fsync,
            reflink: opts.reflink,
            backup: opts.backup,
            resume_paths: None,
            keep_going: false,
        }
    }
}
