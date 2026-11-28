//! Standalone host probe, also usable as the worker for per-route preflight.
use agenthub_sandbox::preflight::{host_only_command, worker};
use std::{env, io, path::Path};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, rest @ ..] if cmd == "sandbox-probe" => worker(rest),
        [host, flag, path] if host == "--host-only" && flag == "--config" => {
            host_only_command(Path::new(path)).await
        }
        _ => Err(io::Error::other(
            "usage: agenthub-preflight --host-only --config PATH",
        )),
    }
}
