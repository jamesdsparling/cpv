/*
 * Copyright © 2024, Steve Smith <tarkasteve@gmail.com>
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

//! Driver configuration support.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::result;
use std::sync::Arc;
use std::str::FromStr;

use crate::errors::XcpError;

/// Enum defining configuration options for handling
/// [reflinks](https://btrfs.readthedocs.io/en/latest/Reflink.html). [FromStr]
/// is supported.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Reflink {
    /// Attempt to reflink and fallback to a copy if it is not
    /// possible.
    #[default]
    Auto,
    /// Always attempt a reflink; return an error if not supported.
    Always,
    /// Always perform a full data copy. Note: when using Linux
    /// accelerated copy operations (the default when available) the
    /// kernel may choose to reflink rather than perform a fully copy
    /// regardless of this setting.
    Never,
}

// String conversion helper as a convenience for command-line parsing.
impl FromStr for Reflink {
    type Err = XcpError;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "always" => Ok(Reflink::Always),
            "auto" => Ok(Reflink::Auto),
            "never" => Ok(Reflink::Never),
            _ => Err(XcpError::InvalidArguments(format!("Unexpected value for 'reflink': {s}"))),
        }
    }
}

/// Enum defining configuration options for handling backups of
/// overwritten files. [FromStr] is supported.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Backup {
    /// Do not create backups.
    None,
    /// Create a numbered backup if a previous backup exists.
    Auto,
    /// Create numbered backups. Numbered backups follow the semantics
    /// of `cp` numbered backups (e.g. `file.txt.~123~`).
    Numbered,
}

impl FromStr for Backup {
    type Err = XcpError;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "none" | "off" => Ok(Backup::None),
            "auto" => Ok(Backup::Auto),
            "numbered" => Ok(Backup::Numbered),
            _ => Err(XcpError::InvalidArguments(format!("Unexpected value for 'backup': {s}"))),
        }
    }
}

/// What to do when a file's destination already exists. [FromStr] is
/// supported. Existing directories are merged into, not treated as a
/// conflict, except by [Conflict::Abort].
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Conflict {
    /// Replace the existing file (the default). [Config::backup] still
    /// applies, as `--backup` does in `xcp`.
    #[default]
    Overwrite,
    /// Keep the existing file and report a
    /// [StatusUpdate::Skipped](crate::feedback::StatusUpdate::Skipped).
    Skip,
    /// Skip the file if the destination looks identical (same type and
    /// size, and the same modification time for files; the same link
    /// text for symlinks), otherwise overwrite it. Used to resume a job.
    SkipIdentical,
    /// Rename the existing file to a numbered backup
    /// (`file.txt.~N~`) before copying, whatever [Config::backup] says.
    Backup,
    /// Stop the whole job at the first existing destination, including
    /// an existing directory. This is `xcp --no-clobber`.
    Abort,
}

impl FromStr for Conflict {
    type Err = XcpError;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "overwrite" => Ok(Conflict::Overwrite),
            "skip" => Ok(Conflict::Skip),
            "skip-identical" => Ok(Conflict::SkipIdentical),
            "backup" => Ok(Conflict::Backup),
            "abort" => Ok(Conflict::Abort),
            _ => Err(XcpError::InvalidArguments(format!("Unexpected value for 'conflict': {s}"))),
        }
    }
}

/// How a move checks each copied file before deleting its source; see
/// [crate::mover]. [FromStr] is supported.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Verify {
    /// The destination has the source's type and size (the same link
    /// text for symlinks). The default.
    #[default]
    Size,
    /// As `Size`, and the contents of regular files are read on both
    /// sides and compared byte for byte.
    Contents,
}

impl FromStr for Verify {
    type Err = XcpError;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "size" => Ok(Verify::Size),
            "contents" => Ok(Verify::Contents),
            _ => Err(XcpError::InvalidArguments(format!("Unexpected value for 'verify': {s}"))),
        }
    }
}

/// A structure defining the runtime options for copy-drivers. This
/// would normally be passed to `load_driver()`.
#[derive(Clone, Debug)]
pub struct Config {
    /// Number of parallel workers. 0 means use the number of logical
    /// CPUs (the default).
    pub workers: usize,

    /// Block size for operations. Defaults to the full file size. Use
    /// a smaller value for finer-grained feedback.
    pub block_size: u64,

    /// Use .gitignore if present.
    ///
    /// NOTE: This is fairly basic at the moment, and only honours a
    /// .gitignore in the directory root for each source directory;
    /// global or sub-directory ignores are skipped. Default is
    /// `false`.
    pub gitignore: bool,

    /// What to do when a destination already exists. Default is
    /// [Conflict::Overwrite]; `xcp --no-clobber` maps to
    /// [Conflict::Abort].
    pub conflict: Conflict,

    /// Do not copy the file permissions. Default is `false`.
    pub no_perms: bool,

    /// Do not copy the file permissions. Default is `false`.
    pub no_timestamps: bool,

    /// Copy ownership.
    ///
    /// Whether to copy ownship (user/group).  This option requires
    /// root permissions or appropriate capabilities; if the attempt
    /// to copy ownership fails a warning is issued but the operation
    /// continues.
    pub ownership: bool,

    /// Dereference symlinks. Default is `false`.
    pub dereference: bool,

    /// Target should not be a directory.
    ///
    /// Analogous to cp's no-target-directory. Expected behavior is that when
    /// copying a directory to another directory, instead of creating a sub-folder
    /// in target, overwrite target. Default is 'false`.
    pub no_target_directory: bool,

    /// Sync each file to disk after writing. Default is `false`.
    pub fsync: bool,

    /// Reflink options.
    ///
    /// Whether and how to use reflinks. 'auto' (the default) will
    /// attempt to reflink and fallback to a copy if it is not
    /// possible, 'always' will return an error if it cannot reflink,
    /// and 'never' will always perform a full data copy.
    pub reflink: Reflink,

    /// Backup options
    ///
    /// Whether to create backups of overwritten files. Current
    /// options are `None` or 'Numbered'. Numbered backups follow the
    /// semantics of `cp` numbered backups
    /// (e.g. `file.txt.~123~`). Default is `None`.
    pub backup: Backup,

    /// Resuming an interrupted run: the source files that run had
    /// started copying. Those are handled with
    /// [Conflict::SkipIdentical] (finished ones skipped, a partial
    /// one copied again); every other path keeps `conflict`. A target
    /// identical to its source (a directory, the same symlink, a file
    /// of the same size and mtime) is then never a conflict, as the
    /// interrupted run may have made it. Default is `None`.
    pub resume_paths: Option<Arc<HashSet<PathBuf>>>,

    /// Keep going after a per-file error. Each file that cannot be
    /// copied (or linked, or created) is reported once as a
    /// [StatusUpdate::Error](crate::feedback::StatusUpdate::Error)
    /// naming its source path, its partial destination is removed and
    /// the remaining files are copied. The copy then returns
    /// [XcpError::FilesFailed] with the number of failed files, or
    /// `Ok` if none failed. A cancel, [Conflict::Abort] and errors
    /// outside a single file (walking the tree) still stop the copy.
    /// Default is `false`: the first error stops the copy.
    pub keep_going: bool,
}

impl Config {
    /// The conflict policy for the source path `from`: see
    /// [Config::resume_paths].
    pub fn conflict_for(&self, from: &Path) -> Conflict {
        match &self.resume_paths {
            Some(paths) if paths.contains(from) => Conflict::SkipIdentical,
            _ => self.conflict,
        }
    }

    /// Whether this run resumes an interrupted one.
    pub(crate) fn resuming(&self) -> bool {
        self.resume_paths.is_some()
    }

    pub(crate) fn num_workers(&self) -> usize {
        if self.workers == 0 {
            num_cpus::get()
        } else {
            self.workers
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            workers: num_cpus::get(),
            block_size: u64::MAX,
            gitignore: false,
            conflict: Conflict::Overwrite,
            no_perms: false,
            no_timestamps: false,
            ownership: false,
            dereference: false,
            no_target_directory: false,
            fsync: false,
            reflink: Reflink::Auto,
            backup: Backup::None,
            resume_paths: None,
            keep_going: false,
        }
    }
}
