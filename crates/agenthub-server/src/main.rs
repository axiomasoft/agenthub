use agenthub_ingest::IngestError;
use agenthub_sandbox::preflight::{host_only_command, worker};
use std::{env, io, path::Path};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, rest @ ..] if cmd == "sandbox-probe" => worker(rest),
        [cmd, mode, flag, path]
            if cmd == "preflight" && mode == "--host-only" && flag == "--config" =>
        {
            host_only_command(Path::new(path)).await
        }
        [cmd, spec_flag, spec, out_flag, out]
            if cmd == "ingest-worker" && spec_flag == "--spec" && out_flag == "--out" =>
        {
            agenthub_ingest::worker::run_worker(Path::new(spec), Path::new(out))
                .await
                .map(|_| ())
                .map_err(|error| {
                    // Parser errors may carry untrusted upload contents.
                    let code = match error {
                        IngestError::Invalid(_) => "ingest_invalid_input",
                        IngestError::Limit(_) => "ingest_limit_exceeded",
                        IngestError::Io(_) => "ingest_io_error",
                        IngestError::Zip(_) => "ingest_invalid_zip",
                        IngestError::Xml(_) => "ingest_invalid_xml",
                        IngestError::Json(_) => "ingest_invalid_json",
                        IngestError::Http(_) | IngestError::Join(_) => "ingest_processing_error",
                    };
                    io::Error::other(code)
                })
        }
        _ => Err(io::Error::other(
            "expected preflight --host-only --config PATH or ingest-worker --spec PATH --out DIR",
        )),
    }
}
