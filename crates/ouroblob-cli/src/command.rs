use std::ffi::OsString;
use std::io;
use std::io::Write;
use std::path::PathBuf;

use compio::runtime::Runtime;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::accept_loss;
use crate::banner;
use crate::check;
use crate::compactor;
use crate::compactor_config::CompactorConfig;
use crate::config::Config;
use crate::error::Error;
use crate::files;
use crate::forget_namespace;
use crate::forget_namespace::Forget;
use crate::gateway;
use crate::gateway_config::GatewayConfig;
use crate::logs;
use crate::node;
use crate::shelves;
use crate::shelves::Task;
use crate::shelves::Which;
use crate::status;
use crate::upgrade;

const HELP: &str = "\
Usage:
  ouroblob node <config file>         Run a node
  ouroblob s3 <config file>           Run a gateway, which speaks S3. `ouroblob gateway`
                                      is the same
  ouroblob compactor <config file>    Free the space of deleted objects, and repair
                                      copies. One works at a time, however many run
  ouroblob status <config file> [--json]
                                      Show the nodes, the disks, and whether data has
                                      too few copies. It takes the config of any program
  ouroblob finish-upgrade <config file>
                                      Allow what older versions don't know. There is no
                                      way back. Stop everything older first: this sees
                                      nodes and the compactor that works, but no
                                      gateways, other compactors and programs with the SDK
  ouroblob check <config file>        Tell what the last daily check has found on each
                                      shelf. It fails if copies are bad and not replaced
                                      yet. It reads only `[oxia]` of any config file
  ouroblob accept-loss <config file> [<namespace>]
                                      Delete unused data again after Oxia has lost records.
                                      What only they knew of is deleted then. If that was a
                                      namespace with keys of users, name it first: it is made
                                      known again, and nothing else happens. Read
                                      skills/backup first
  ouroblob forget-namespace <config file> <namespace> --delete-data [--delete-keys]
                                      Give up a namespace of Oxia with keys of users. It
                                      is closed first, which takes a minute. A day later,
                                      run it again: then all data of its values is deleted.
                                      With --delete-keys also if it still has keys, and
                                      these as well
  ouroblob forget-namespace <config file> <namespace> --take-back
                                      Open it again, as long as nothing is deleted
  ouroblob --help                     Print this help
  ouroblob --version                  Print the version

Take disks out of service. Each reads only `[oxia]` of the config file:
  ouroblob shelves <config file>                    List all shelves
  ouroblob drain <config file> shelf <id>           Move the data of a shelf to others
  ouroblob drain <config file> node <id>            The same for all shelves of a node
  ouroblob undrain <config file> shelf|node <id>    Use them again
  ouroblob forget <config file> <id>                Give up on a shelf that is drained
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
    Shelves { config: PathBuf, task: Task },
    Status { config: PathBuf, is_json: bool },
    FinishUpgrade { config: PathBuf },
    AcceptLoss { config: PathBuf, namespace: Option<String> },
    ForgetNamespace { config: PathBuf, namespace: String, forget: Forget },
    Check { config: PathBuf },
}

impl Command {
    /// Reads the arguments that come after the name of the program.
    pub(crate) fn parse(args: &[OsString]) -> Result<Self, Error> {
        match args {
            [flag] if flag == "--help" => Ok(Self::Help),
            [flag] if flag == "--version" => Ok(Self::Version),
            [node, config] if node == "node" => Ok(Self::Node { config: config.into() }),
            [s3, config] if s3 == "s3" || s3 == "gateway" => Ok(Self::Gateway { config: config.into() }),
            [compactor, config] if compactor == "compactor" => Ok(Self::Compactor { config: config.into() }),
            [finish, config] if finish == "finish-upgrade" => {
                Ok(Self::FinishUpgrade { config: config.into() })
            }
            [accept, config, namespace @ ..] if accept == "accept-loss" && namespace.len() <= 1 => {
                let name = |name: &OsString| name.to_str().map(str::to_owned).ok_or(Error::Arguments);
                let namespace = namespace.first().map(name).transpose()?;
                Ok(Self::AcceptLoss { config: config.into(), namespace })
            }
            [forget, config, namespace, flags @ ..] if forget == "forget-namespace" => {
                let namespace = namespace.to_str().ok_or(Error::Arguments)?.to_owned();
                if let [flag] = flags
                    && flag == "--take-back"
                {
                    let forget = Forget::TakeBack;
                    return Ok(Self::ForgetNamespace { config: config.into(), namespace, forget });
                }
                let has = |flag: &str| flags.iter().any(|found| found == flag);
                let (deletes_data, deletes_keys) = (has("--delete-data"), has("--delete-keys"));
                if flags.len() != usize::from(deletes_data) + usize::from(deletes_keys) {
                    return Err(Error::Arguments);
                }
                let forget = Forget::GiveUp { deletes_data, deletes_keys };
                Ok(Self::ForgetNamespace { config: config.into(), namespace, forget })
            }
            [status, config] if status == "status" => {
                Ok(Self::Status { config: config.into(), is_json: false })
            }
            [status, config, json] | [status, json, config] if status == "status" && json == "--json" => {
                Ok(Self::Status { config: config.into(), is_json: true })
            }
            [shelves, config] if shelves == "shelves" => {
                Ok(Self::Shelves { config: config.into(), task: Task::List })
            }
            [verb, config, what, more @ ..] => {
                let id = |id: &OsString| id.to_str().and_then(|id| id.parse().ok()).ok_or(Error::Arguments);
                let task = match (verb.to_str(), what.to_str(), more) {
                    (Some("forget"), _, []) => Task::Forget(ShelfId::new(id(what)?)),
                    (Some(verb @ ("drain" | "undrain")), Some(kind), [which]) => {
                        let which = match kind {
                            "shelf" => Which::Shelf(ShelfId::new(id(which)?)),
                            "node" => Which::Node(NodeId::new(id(which)?)),
                            _ => return Err(Error::Arguments),
                        };
                        if verb == "drain" { Task::Drain(which) } else { Task::Undrain(which) }
                    }
                    _ => return Err(Error::Arguments),
                };
                Ok(Self::Shelves { config: config.into(), task })
            }
            [check, config] if check == "check" => Ok(Self::Check { config: config.into() }),
            _ => Err(Error::Arguments),
        }
    }

    pub(crate) fn run(self) -> Result<(), Error> {
        let runtime = || Runtime::new().map_err(Error::Runtime);
        match self {
            Self::Help => print(HELP),
            Self::Version => print(VERSION),
            Self::Status { config, is_json } => print(&status::run(&runtime()?, &config, is_json)?),
            Self::Node { config: path } => {
                let runtime = runtime()?;
                let config = runtime.block_on(Config::read(&path))?;
                logs::init()?;
                files::raise_limit();
                banner::show(&banner::node_facts(&config.oxia(), &config.node()));
                node::run(&runtime, &path, config)
            }
            Self::Gateway { config: path } => {
                let runtime = runtime()?;
                let config = runtime.block_on(GatewayConfig::read(&path))?;
                logs::init()?;
                files::raise_limit();
                banner::show(&banner::gateway_facts(&config.oxia(), config.zone(), &config.server()));
                gateway::run(&runtime, &path, config)
            }
            Self::Compactor { config: path } => {
                let runtime = runtime()?;
                let config = runtime.block_on(CompactorConfig::read(&path))?;
                logs::init()?;
                files::raise_limit();
                banner::show(&banner::compactor_facts(&config.oxia()));
                compactor::run(&runtime, &path, config)
            }
            Self::Shelves { config, task } => {
                logs::init()?;
                print(&shelves::run(&runtime()?, &config, task)?)
            }
            Self::FinishUpgrade { config } => {
                logs::init()?;
                print(&upgrade::finish(&runtime()?, &config)?)
            }
            Self::AcceptLoss { config, namespace } => {
                logs::init()?;
                print(&accept_loss::run(&runtime()?, &config, namespace.as_deref())?)
            }
            Self::ForgetNamespace { config, namespace, forget } => {
                logs::init()?;
                print(&forget_namespace::run(&runtime()?, &config, &namespace, forget)?)
            }
            Self::Check { config } => {
                logs::init()?;
                let (told, is_bad) = check::run(&runtime()?, &config)?;
                print(&told)?;
                if is_bad { Err(Error::BadCopies) } else { Ok(()) }
            }
        }
    }
}

fn print(text: &str) -> Result<(), Error> {
    io::stdout().write_all(text.as_bytes()).map_err(Error::Output)
}
