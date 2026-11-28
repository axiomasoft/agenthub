use crate::{AuthError, fault, invalid};
use portable_pty::{PtySize, native_pty_system};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::{
        fd::{AsRawFd, BorrowedFd},
        unix::fs::OpenOptionsExt,
    },
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{io::unix::AsyncFd, sync::broadcast, time::Instant};
use tokio_util::sync::CancellationToken;

/// The sandbox spawner opens the already allocated slave as its controlling
/// terminal after setsid, so PTYs share the pipe launcher's cgroup/FD handling.
pub struct PtyFlow {
    master: AsyncFd<File>,
    output: broadcast::Sender<Vec<u8>>,
    attached: AtomicBool,
    expires: Instant,
    closed: CancellationToken,
}
impl PtyFlow {
    #[allow(unsafe_code)]
    pub fn open(
        expires: Instant,
        closed: CancellationToken,
    ) -> Result<(Arc<Self>, File), AuthError> {
        let pair = native_pty_system()
            .openpty(PtySize::default())
            .map_err(fault)?;
        let slave = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(nix::libc::O_NOCTTY)
            .open(pair.master.tty_name().ok_or(invalid("missing PTY slave"))?)
            .map_err(fault)?;
        let fd = pair
            .master
            .as_raw_fd()
            .ok_or(invalid("missing PTY master"))?;
        // SAFETY: pair.master owns the live descriptor throughout the duplication.
        let file = File::from(
            unsafe { BorrowedFd::borrow_raw(fd) }
                .try_clone_to_owned()
                .map_err(fault)?,
        );
        nix::fcntl::fcntl(
            file.as_raw_fd(),
            nix::fcntl::FcntlArg::F_SETFL(nix::fcntl::OFlag::O_NONBLOCK),
        )
        .map_err(fault)?;
        let (output, _) = broadcast::channel(32);
        // SAFETY: the owned File stays open and nonblocking for the registration lifetime.
        let master = unsafe { AsyncFd::register(file) }.map_err(fault)?;
        Ok((
            Arc::new(Self {
                master,
                output,
                attached: AtomicBool::new(false),
                expires,
                closed,
            }),
            slave,
        ))
    }
    pub(crate) async fn read(&self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let mut ready = self.master.readable().await?;
            match ready.try_io(|fd| fd.get_ref().read(buf)) {
                Ok(Err(e)) if e.raw_os_error() == Some(nix::libc::EIO) => return Ok(0),
                Ok(result) => return result,
                Err(_) => continue,
            }
        }
    }
    /// Read one chunk for the login parser and forward the same sanitized bytes to the current WS owner.
    pub async fn read_output(
        &self,
        filter: &mut crate::osc_filter::OscSanitizer,
    ) -> std::io::Result<Option<Vec<u8>>> {
        let mut buf = [0; 4096];
        let n = tokio::select! {biased;
            _=self.closed.cancelled()=>return Ok(None),
            _=tokio::time::sleep_until(self.expires)=>return Ok(None),
            r=self.read(&mut buf)=>r?,
        };
        if n == 0 {
            return Ok(None);
        }
        let bytes = filter.filter(&buf[..n]);
        if !bytes.is_empty() {
            let _ = self.output.send(bytes.clone());
        }
        Ok(Some(bytes))
    }
    async fn input(&self, mut bytes: &[u8]) -> Result<(), AuthError> {
        if bytes.len() > 4096 {
            return Err(invalid("PTY input too large"));
        }
        while !bytes.is_empty() {
            let mut ready = tokio::select! {biased;
                _=self.closed.cancelled()=>return Err(AuthError::Cancelled),
                _=tokio::time::sleep_until(self.expires)=>return Err(invalid("expired PTY")),
                r=self.master.writable()=>r.map_err(fault)?,
            };
            if let Ok(result) = ready.try_io(|fd| fd.get_ref().write(bytes)) {
                let n = result.map_err(fault)?;
                if n == 0 {
                    return Err(invalid("closed PTY"));
                }
                bytes = &bytes[n..];
            }
        }
        Ok(())
    }
    pub fn valid_code(code: &str) -> bool {
        !code.is_empty() && code.len() <= 2048 && code.bytes().all(|b| b.is_ascii_graphic())
    }
    pub async fn submit_code(&self, code: &str) -> Result<(), AuthError> {
        if !Self::valid_code(code) {
            return Err(invalid("invalid authorization code"));
        }
        self.input(format!("{code}\n").as_bytes()).await
    }
    pub fn attach(self: &Arc<Self>) -> Result<PtyWsBridgeHandle, AuthError> {
        if self.closed.is_cancelled() || Instant::now() >= self.expires {
            return Err(invalid("expired PTY"));
        }
        if self.attached.swap(true, Ordering::AcqRel) {
            return Err(AuthError::Conflict("PTY already attached".into()));
        }
        Ok(PtyWsBridgeHandle {
            flow: self.clone(),
            rx: self.output.subscribe(),
        })
    }
}
pub struct PtyWsBridgeHandle {
    flow: Arc<PtyFlow>,
    rx: broadcast::Receiver<Vec<u8>>,
}
impl PtyWsBridgeHandle {
    pub async fn write(&self, bytes: &[u8]) -> Result<(), AuthError> {
        self.flow.input(bytes).await
    }
    pub async fn read(&mut self) -> Result<Vec<u8>, AuthError> {
        tokio::select! {biased;
            _=self.flow.closed.cancelled()=>Err(AuthError::Cancelled),
            _=tokio::time::sleep_until(self.flow.expires)=>Err(invalid("expired PTY")),
            bytes=self.rx.recv()=>bytes.map_err(fault),
        }
    }
}
impl Drop for PtyWsBridgeHandle {
    fn drop(&mut self) {
        self.flow.attached.store(false, Ordering::Release);
    }
}
