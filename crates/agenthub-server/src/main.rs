use agenthub_ingest::{IngestError, worker::IngestSpec};
use agenthub_sandbox::workspace::read_artifact;
use clap::{Parser, Subcommand};
use std::{
    io,
    path::{Path, PathBuf},
};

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
    Healthcheck {
        #[arg(long)]
        url: Option<String>,
    },
    Models {
        #[arg(long, default_value = "/etc/agenthub/agenthub.toml")]
        config: PathBuf,
        #[arg(long)]
        api_url: Option<String>,
    },
    Accounts {
        #[command(subcommand)]
        action: AccountsCommand,
    },
    Auth {
        #[command(subcommand)]
        action: AuthCommand,
    },
    Cleanup {
        #[command(subcommand)]
        action: CleanupCommand,
    },
    BuildInfo,
}

#[derive(Subcommand)]
enum AccountsCommand {
    List {
        #[arg(long, default_value = "/etc/agenthub/agenthub.toml")]
        config: PathBuf,
        #[arg(long)]
        api_url: Option<String>,
    },
    Probe {
        #[arg(long, default_value = "/etc/agenthub/agenthub.toml")]
        config: PathBuf,
        #[arg(long)]
        api_url: Option<String>,
        #[arg(long)]
        account: String,
    },
}

#[derive(Subcommand)]
enum AuthCommand {
    Login {
        #[arg(long, default_value = "/etc/agenthub/agenthub.toml")]
        config: PathBuf,
        #[arg(long)]
        api_url: Option<String>,
        #[arg(long)]
        account: String,
        #[arg(long)]
        flow: Option<String>,
        #[arg(long)]
        refresh: bool,
    },
}

#[derive(Subcommand)]
enum CleanupCommand {
    Run {
        #[arg(long, default_value = "/etc/agenthub/agenthub.toml")]
        config: PathBuf,
        #[arg(long)]
        api_url: Option<String>,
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
            let input = spec
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let spec_name = spec
                .file_name()
                .ok_or_else(|| io::Error::other("ingest_invalid_input"))?;
            let spec_bytes = read_artifact(input, Path::new(spec_name), 4 << 20)
                .map_err(|_| io::Error::other("ingest_invalid_input"))?;
            let parsed: IngestSpec = serde_json::from_slice(&spec_bytes)
                .map_err(|_| io::Error::other("ingest_invalid_json"))?;
            let registry = agenthub_server::packs::normalizer_registry(&parsed.enabled_packs)
                .map_err(|_| io::Error::other("ingest_processing_error"))?;
            agenthub_ingest::worker::run_worker(&spec, &out, &registry)
                .await
                .map_err(|error| {
                    let code = match error {
                        IngestError::Invalid(_) => "ingest_invalid_input",
                        IngestError::Limit(_) => "ingest_limit_exceeded",
                        IngestError::ProfileUnavailable(_) => "ingest_profile_unavailable",
                        IngestError::Io(_) => "ingest_io_error",
                        IngestError::Zip(_) => "ingest_invalid_zip",
                        IngestError::Json(_) => "ingest_invalid_json",
                        IngestError::Join(_) => "ingest_processing_error",
                    };
                    io::Error::other(code)
                })?;
            Ok(())
        }
        Command::BuildInfo => {
            let compiled_packs = agenthub_server::packs::compiled_packs();
            let features: &[&str] = if cfg!(feature = "pack-document-analysis") {
                &["pack-document-analysis"]
            } else {
                &[]
            };
            let info = serde_json::json!({
                "version": env!("CARGO_PKG_VERSION"),
                "features": features,
                "compiled_packs": compiled_packs,
            });
            println!("{info}");
            Ok(())
        }
        Command::Healthcheck { url } => {
            agenthub_server::cli_admin::healthcheck(url.as_deref()).await
        }
        Command::Models { config, api_url } => {
            agenthub_server::cli_admin::models(&config, api_url.as_deref()).await
        }
        Command::Accounts { action } => match action {
            AccountsCommand::List { config, api_url } => {
                agenthub_server::cli_admin::accounts_list(&config, api_url.as_deref()).await
            }
            AccountsCommand::Probe {
                config,
                api_url,
                account,
            } => {
                agenthub_server::cli_admin::accounts_probe(&config, api_url.as_deref(), &account)
                    .await
            }
        },
        Command::Auth { action } => match action {
            AuthCommand::Login {
                config,
                api_url,
                account,
                flow,
                refresh,
            } => {
                agenthub_server::cli_admin::auth_login(
                    &config,
                    api_url.as_deref(),
                    &account,
                    flow,
                    refresh,
                )
                .await
            }
        },
        Command::Cleanup { action } => match action {
            CleanupCommand::Run { config, api_url } => {
                agenthub_server::cli_admin::cleanup_run(&config, api_url.as_deref()).await
            }
        },
    }
}
