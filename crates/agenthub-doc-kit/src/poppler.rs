//! One monotonic budget per PDF operation. The outer supervisor still owns
//! the whole session and reaps any descendants adopted after forced shutdown.
use crate::{DocKitError, Result};
use nix::{
    errno::Errno,
    fcntl::{FcntlArg, OFlag, fcntl},
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use std::{
    io::{ErrorKind, Read},
    os::{fd::AsRawFd, unix::process::CommandExt},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

const CLEANUP: Duration = Duration::from_millis(500);
const POLL: Duration = Duration::from_millis(5);
pub struct PdfBudget<'a> {
    deadline: Instant,
    cancel: &'a AtomicBool,
}

impl Default for PdfBudget<'static> {
    fn default() -> Self {
        static NEVER: AtomicBool = AtomicBool::new(false);
        let ms = std::env::var("DOC_KIT_PDF_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30_000);
        Self::new(Duration::from_millis(ms), &NEVER)
    }
}

impl<'a> PdfBudget<'a> {
    pub fn new(remaining: Duration, cancel: &'a AtomicBool) -> Self {
        let bounded = remaining.min(Duration::from_secs(120));
        Self {
            deadline: Instant::now() + bounded.saturating_sub(CLEANUP.min(bounded / 4)),
            cancel,
        }
    }

    fn check(&self) -> Result<()> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(DocKitError::PdfCancelled);
        }
        if Instant::now() >= self.deadline {
            return Err(DocKitError::PdfTimeout);
        }
        Ok(())
    }

    pub(crate) fn run(&self, cmd: &mut Command, limit: usize) -> Result<Vec<u8>> {
        self.check()?;
        let mut child = cmd
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                if e.kind() == ErrorKind::NotFound {
                    DocKitError::UnsupportedOrMissingTool("poppler-utils not installed".into())
                } else {
                    failure("pdf_spawn_failed")
                }
            })?;
        let group = Pid::from_raw(child.id() as i32);
        let result = self.collect(&mut child, limit);
        // Even a successful leader can leave a background worker behind.
        if !stop(&mut child, group) {
            return Err(DocKitError::PdfStopUnconfirmed);
        }
        result
    }

    fn collect(&self, child: &mut Child, limit: usize) -> Result<Vec<u8>> {
        let mut stdout = child.stdout.take().ok_or_else(|| failure("pdf_pipe"))?;
        let mut stderr = child.stderr.take().ok_or_else(|| failure("pdf_pipe"))?;
        for fd in [stdout.as_raw_fd(), stderr.as_raw_fd()] {
            fcntl(fd, FcntlArg::F_SETFL(OFlag::O_NONBLOCK)).map_err(|_| failure("pdf_pipe"))?;
        }
        let mut output = Vec::new();
        let mut errors = Vec::new();
        loop {
            self.check()?;
            let before = output.len() + errors.len();
            let out_done = drain(&mut stdout, &mut output, limit)?;
            let err_done = drain(&mut stderr, &mut errors, 128 * 1024)?;
            if out_done
                && err_done
                && let Some(status) = child.try_wait().map_err(|_| failure("pdf_wait"))?
            {
                return if status.success() {
                    Ok(output)
                } else {
                    Err(failure("pdf_nonzero_exit"))
                };
            }
            if before == output.len() + errors.len() {
                thread::sleep(POLL);
            }
        }
    }
}

fn failure(reason: &str) -> DocKitError {
    DocKitError::Internal(reason.into())
}

fn drain(pipe: &mut impl Read, bytes: &mut Vec<u8>, limit: usize) -> Result<bool> {
    let mut buf = [0; 16384];
    match pipe.read(&mut buf) {
        Ok(0) => Ok(true),
        Ok(n) if n > limit - bytes.len() => {
            Err(DocKitError::LimitExceeded("pdf_output_limit".into()))
        }
        Ok(n) => {
            bytes.extend_from_slice(&buf[..n]);
            Ok(false)
        }
        Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => Ok(false),
        Err(_) => Err(failure("pdf_pipe")),
    }
}

fn stop(child: &mut Child, group: Pid) -> bool {
    let deadline = Instant::now() + CLEANUP;
    loop {
        let gone = matches!(killpg(group, Signal::SIGKILL), Err(Errno::ESRCH));
        if matches!(child.try_wait(), Ok(Some(_))) && gone {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(POLL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cancellation_stops_tool() {
        let cancelled = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                thread::sleep(Duration::from_millis(100));
                cancelled.store(true, Ordering::Release);
            });
            let budget = PdfBudget::new(Duration::from_secs(3), &cancelled);
            let result = budget.run(Command::new("sleep").arg("30"), 1);
            assert!(matches!(result, Err(DocKitError::PdfCancelled)));
        });
    }
}
