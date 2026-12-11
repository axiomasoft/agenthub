//! Standalone host probe, also usable as the worker for per-route preflight.
use agenthub_sandbox::preflight::{host_only_command, worker};
use std::{env, io, path::Path};

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, rest @ ..] if cmd == "sandbox-probe" => worker(rest),
        [host, flag, path] if host == "--host-only" && flag == "--config" => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(host_only_command(Path::new(path)))
        }
        _ => Err(io::Error::other(
            "usage: agenthub-preflight --host-only --config PATH",
        )),
    }
}
