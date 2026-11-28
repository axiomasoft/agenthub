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
