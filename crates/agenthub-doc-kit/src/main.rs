#![forbid(unsafe_code)]

use std::path::PathBuf;

use agenthub_doc_kit::{OutputFormat, Result, excel, inspect, pdf, reference};
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "agenthub-doc-kit",
    version,
    about = "Generic document inspection and spreadsheet/PDF coordinate extraction toolkit"
)]
struct Cli {
    #[arg(long, global = true)]
    json: bool,
    #[arg(long, global = true, default_value_t = 3_145_728)]
    max_bytes: usize,
    #[arg(long, global = true, default_value_t = 20_000)]
    max_rows: usize,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Inspect document metadata, sheets/pages, and sample text
    Inspect {
        file: PathBuf,
        #[arg(long, value_delimiter = ',')]
        exclude_sheets: Vec<String>,
    },
    /// Dump visible (or specified) Excel/ODS sheets with sheet:S:row:R coordinates
    ExcelDump {
        file: PathBuf,
        #[arg(long)]
        sheet: Option<String>,
        #[arg(long)]
        include_hidden: bool,
        #[arg(long, value_delimiter = ',')]
        exclude_sheets: Vec<String>,
        #[arg(long, value_enum, default_value_t = OutputFormat::Tsv)]
        format: OutputFormat,
    },
    /// Extract layout-preserving PDF text with page:P:line:L coordinates
    PdfExtract {
        file: PathBuf,
        /// Inclusive 1-based page range, e.g. "1..15" or "5"
        #[arg(long)]
        pages: Option<String>,
        #[arg(long, value_enum, default_value_t = OutputFormat::Tsv)]
        format: OutputFormat,
    },
    /// Build a compact UTF-8 reference bundle
    PrepareReference {
        file: PathBuf,
        #[arg(long)]
        pages: Option<String>,
        #[arg(long, value_delimiter = ',')]
        exclude_sheets: Vec<String>,
    },
}

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Inspect {
            file,
            exclude_sheets,
        } => {
            let report = inspect::inspect_file(&file, &exclude_sheets)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&report)
                    .map_err(|e| agenthub_doc_kit::DocKitError::Internal(e.to_string()))?
            );
        }
        Commands::ExcelDump {
            file,
            sheet,
            include_hidden,
            exclude_sheets,
            format,
        } => {
            let fmt = if cli.json { OutputFormat::Json } else { format };
            let out = excel::dump_workbook(
                &file,
                sheet.as_deref(),
                include_hidden,
                &exclude_sheets,
                cli.max_rows,
                fmt,
            )?;
            if cli.json && fmt == OutputFormat::Json {
                let parsed: serde_json::Value = serde_json::from_str(&out)
                    .map_err(|e| agenthub_doc_kit::DocKitError::Internal(e.to_string()))?;
                println!(
                    "{}",
                    serde_json::json!({ "schema_version": 1, "sheets": parsed })
                );
            } else {
                print!("{out}");
            }
        }
        Commands::PdfExtract {
            file,
            pages,
            format,
        } => {
            let fmt = if cli.json { OutputFormat::Json } else { format };
            let range = pdf::parse_page_range(pages.as_deref())?;
            let out = pdf::extract_pdf(&file, range, fmt)?;
            if cli.json && fmt == OutputFormat::Json {
                let parsed: serde_json::Value = serde_json::from_str(&out)
                    .map_err(|e| agenthub_doc_kit::DocKitError::Internal(e.to_string()))?;
                println!(
                    "{}",
                    serde_json::json!({ "schema_version": 1, "pages": parsed })
                );
            } else {
                print!("{out}");
            }
        }
        Commands::PrepareReference {
            file,
            pages,
            exclude_sheets,
        } => {
            let range = pdf::parse_page_range(pages.as_deref())?;
            let out = reference::build_reference_bundle(
                &file,
                cli.max_bytes,
                range,
                &exclude_sheets,
                cli.max_rows,
            )?;
            if cli.json {
                let envelope =
                    serde_json::json!({ "schema_version": 1, "bundle": out }).to_string();
                if envelope.len() >= cli.max_bytes {
                    return Err(agenthub_doc_kit::DocKitError::LimitExceeded(
                        "JSON reference exceeds the byte limit".into(),
                    ));
                }
                println!("{envelope}");
            } else {
                print!("{out}");
            }
        }
    }
    Ok(())
}

fn main() {
    let cli = Cli::parse();
    if let Err(err) = run(cli) {
        eprintln!("{err}");
        std::process::exit(err.exit_code());
    }
}
