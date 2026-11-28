use agenthub_ingest::IngestError;
use clap::{Parser, Subcommand};
use std::{io, path::PathBuf};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Serve {
        #[arg(long)]
        config: PathBuf,
    },
    Preflight {
        #[arg(long)]
        host_only: bool,
        #[arg(long)]
        config: PathBuf,
    },
    IngestWorker {
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
}

fn main() -> agenthub_server::ServerResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [cmd, rest @ ..] = args.as_slice()
        && cmd == "sandbox-probe"
    {
        return Ok(agenthub_sandbox::preflight::worker(rest)?);
    }
    let command = Cli::parse().command;
    // Ingest workers run inside pids.max and need no per-CPU scheduler threads.
    let mut runtime = if matches!(&command, Command::Serve { .. }) {
        tokio::runtime::Builder::new_multi_thread()
    } else {
        tokio::runtime::Builder::new_current_thread()
    };
    runtime.enable_all().build()?.block_on(run(command))
}

async fn run(command: Command) -> agenthub_server::ServerResult<()> {
    match command {
        Command::Serve { config } => {
            agenthub_server::init_tracing()?;
            agenthub_server::serve(agenthub_server::load_config(&config)?).await
        }
        Command::Preflight { host_only, config } => {
            agenthub_server::preflight(&agenthub_server::load_config(&config)?, host_only).await
        }
        Command::IngestWorker { spec, out } => {
            agenthub_ingest::worker::run_worker(&spec, &out)
                .await
                .map_err(|error| {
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
                })?;
            Ok(())
        }
    }
}
