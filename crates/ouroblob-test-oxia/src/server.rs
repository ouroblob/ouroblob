use std::os::unix::process::CommandExt;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::OnceLock;

use testcontainers::Container;
use testcontainers::GenericImage;
use testcontainers::ImageExt;
use testcontainers::core::IntoContainerPort;
use testcontainers::core::WaitFor;
use testcontainers::runners::SyncRunner;
use uuid::Uuid;

const IMAGE: &str = "oxia/oxia";
const VERSION: &str = "0.18.0";
const PORT: u16 = 6648;

struct Server {
    address: String,
    _container: Container<GenericImage>,
    _remover: Child,
}

/// Returns the address of the Oxia server that all tests of this process share.
/// The first call starts it, and it is gone soon after the process has ended.
///
/// It has 4 shards, so that keys, sessions and indexes are spread, and only the
/// namespace `default`.
///
/// # Panics
///
/// When the server can't be started, such as on a machine without Docker.
pub fn address() -> &'static str {
    static SERVER: OnceLock<Server> = OnceLock::new();
    &SERVER.get_or_init(start).address
}

fn start() -> Server {
    check_docker();
    let name = format!("ouroblob-test-oxia-{}", Uuid::new_v4());
    let remover = remove_at_exit(&name);
    let container = GenericImage::new(IMAGE, VERSION)
        .with_wait_for(WaitFor::message_on_either_std("Started Grpc server"))
        .with_container_name(name)
        .with_cmd(["oxia", "standalone", "--shards", "4"])
        .with_mapped_port(0, PORT.tcp())
        .with_host_config_modifier(|host| {
            for port in host.port_bindings.iter_mut().flatten().flat_map(|(_, ports)| ports).flatten() {
                port.host_ip = Some("127.0.0.1".to_owned());
            }
        })
        .start()
        .unwrap_or_else(|error| panic!("can't start {IMAGE}:{VERSION} in Docker: {error}"));
    let port = container.get_host_port_ipv4(PORT).expect("the port is mapped");
    Server { address: format!("127.0.0.1:{port}"), _container: container, _remover: remover }
}

fn check_docker() {
    let reason = match Command::new("docker").arg("version").output() {
        Ok(output) if output.status.success() => return,
        Ok(output) => String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        Err(error) => format!("can't run `docker`: {error}"),
    };
    panic!("Docker is needed for the tests with an Oxia server: {reason}");
}

/// Starts a process that removes the container once this one has ended, however
/// it ends: only then does its input end. What is `static` is never dropped, so
/// the container isn't removed by itself.
fn remove_at_exit(name: &str) -> Child {
    Command::new("sh")
        .args(["-c", "cat; docker rm --force --volumes \"$0\"", name])
        .stdin(Stdio::piped())
        // Whoever reads the output of the tests doesn't have to wait for it
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        // Ctrl-C ends the tests, but not this
        .process_group(0)
        .spawn()
        .expect("can run a shell")
}
