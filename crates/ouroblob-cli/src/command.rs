use std::ffi::OsString;
use std::io;
use std::io::Write;
use std::path::PathBuf;

use crate::banner;
use crate::compactor;
use crate::compactor_config::CompactorConfig;
use crate::config::Config;
use crate::error::Error;
use crate::files;
use crate::gateway;
use crate::gateway_config::GatewayConfig;
use crate::logs;
use crate::node;

const HELP: &str = "\
Usage:
  ouroblob node <config file>         Run a node
  ouroblob gateway <config file>      Run a gateway, which speaks S3
  ouroblob compactor <config file>    Free the space of deleted objects, and repair
                                      copies. One works at a time, however many run
  ouroblob --help                     Print this help
  ouroblob --version                  Print the version
";

const VERSION: &str = concat!("ouroblob ", env!("CARGO_PKG_VERSION"), "\n");

/// What the program is asked to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Command {
    Help,
    Version,
    Node { config: PathBuf },
    Gateway { config: PathBuf },
    Compactor { config: PathBuf },
}

impl Command {
    /// Reads the arguments that come after the name of the program.
    pub(crate) fn parse(args: &[OsString]) -> Result<Self, Error> {
        match args {
            [flag] if flag == "--help" => Ok(Self::Help),
            [flag] if flag == "--version" => Ok(Self::Version),
            [node, config] if node == "node" => Ok(Self::Node { config: config.into() }),
            [gateway, config] if gateway == "gateway" => Ok(Self::Gateway { config: config.into() }),
            [compactor, config] if compactor == "compactor" => Ok(Self::Compactor { config: config.into() }),
            _ => Err(Error::Arguments),
        }
    }

    pub(crate) fn run(self) -> Result<(), Error> {
        match self {
            Self::Help => print(HELP),
            Self::Version => print(VERSION),
            Self::Node { config } => {
                let config = Config::read(&config)?;
                logs::init()?;
                files::raise_limit();
                banner::show(&banner::node_facts(&config.oxia(), &config.node()));
                node::run(&config)
            }
            Self::Gateway { config } => {
                let config = GatewayConfig::read(&config)?;
                logs::init()?;
                files::raise_limit();
                banner::show(&banner::gateway_facts(&config.oxia(), config.zone(), &config.server()));
                gateway::run(&config)
            }
            Self::Compactor { config } => {
                let config = CompactorConfig::read(&config)?;
                logs::init()?;
                files::raise_limit();
                banner::show(&banner::compactor_facts(&config.oxia()));
                compactor::run(&config)
            }
        }
    }
}

fn print(text: &str) -> Result<(), Error> {
    io::stdout().write_all(text.as_bytes()).map_err(Error::Output)
}
