use std::net::TcpListener;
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

pub(crate) const IMAGE: &str = "oxia/oxia";
pub(crate) const VERSION: &str = "0.18.0";
pub(crate) const PORT: u16 = 6648;

/// Begins a script with `coordinate`, which runs a coordinator with these arguments for ever.
///
/// The coordinator empties its file before it writes it anew. If it is killed in between, it takes
/// itself for that of a new cluster, with another id, and the servers refuse it for ever. So there is
/// a copy of the last whole file, which ends with the id. It may be older than the servers, so its
/// terms go up by more than they can have risen since: they refuse lower ones.
pub(crate) const COORDINATE: &str = r#"
coordinate() {
    local status=data/cluster-status.json kept=data/kept-status
    while sleep 0.5; do
        cp $status $kept.new && grep -q "^instanceId: ." $kept.new && mv $kept.new $kept
    done 2> /dev/null &
    while :; do
        if [ -e $kept ] && ! grep -q "^instanceId: ." $status; then
            echo "the file of the coordinator was cut by a kill, so it gets the copy"
            while IFS= read -r line; do
                [[ $line =~ ^(\ *term:\ )([0-9]+)$ ]] && line="${BASH_REMATCH[1]}$((BASH_REMATCH[2] + 1000))"
                echo "$line"
            done < $kept > $status
        fi
        oxia coordinator "$@" &
        echo $! > /coordinator
        wait $!
        echo "the coordinator has ended: $?"
        sleep 1
    done
}
"#;

pub(crate) struct Server {
    pub(crate) address: String,
    container: Container<GenericImage>,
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
    &SERVER.get_or_init(|| start("exec oxia standalone --shards 4", &[], 0)).address
}

/// Like [`address`], for another server, which sorts all keys by their bytes.
///
/// # Panics
///
/// When it can't be started.
pub fn natural_address() -> &'static str {
    static SERVER: OnceLock<Server> = OnceLock::new();
    &SERVER.get_or_init(|| start("exec oxia standalone --shards 4 --key-sorting natural", &[], 0)).address
}

/// Like [`address`], for another server, which keeps what has changed only for a second for those
/// who aren't connected.
///
/// # Panics
///
/// When it can't be started.
pub fn forgetful_address() -> &'static str {
    static SERVER: OnceLock<Server> = OnceLock::new();
    let run = "exec oxia standalone --shards 4 --notifications-retention-time 1s";
    &SERVER.get_or_init(|| start(run, &[], 0)).address
}

/// Like [`address`], for another server, which has a second namespace `users`.
///
/// # Panics
///
/// When it can't be started.
pub fn users_address() -> &'static str {
    static SERVER: OnceLock<Server> = OnceLock::new();
    with_users(&SERVER)
}

/// Like [`users_address`], for two more servers.
///
/// # Panics
///
/// When they can't be started.
pub fn two_users_addresses() -> [&'static str; 2] {
    static SERVERS: [OnceLock<Server>; 2] = [const { OnceLock::new() }; 2];
    SERVERS.each_ref().map(with_users)
}

fn with_users(server: &'static OnceLock<Server>) -> &'static str {
    &server.get_or_init(start_with_users).address
}

/// An Oxia server with the namespaces `default` and `users`, which only one test uses, and which can
/// be killed and started again.
pub struct UsersServer(Server);

impl UsersServer {
    /// Starts one.
    ///
    /// # Panics
    ///
    /// When it can't be started, such as on a machine without Docker.
    pub fn start() -> Self {
        Self(start_with_users())
    }

    /// Returns its address, which stays the same.
    pub fn address(&self) -> &str {
        &self.0.address
    }

    /// Kills it, as when its process has crashed. Nobody can reach it until it is started again.
    ///
    /// # Panics
    ///
    /// When Docker fails.
    pub fn kill(&self) {
        self.0.container.stop_with_timeout(Some(0)).expect("Docker works");
    }

    /// Starts it again after [`kill`](Self::kill), with all that it has confirmed. It takes a moment
    /// until it answers.
    ///
    /// # Panics
    ///
    /// When Docker fails.
    pub fn restart(&self) {
        self.0.container.start().expect("Docker works");
    }

    /// Returns the last lines of its log.
    ///
    /// # Panics
    ///
    /// When Docker can't be run.
    pub fn last_lines(&self) -> String {
        last_lines(self.0.container.id())
    }
}

fn start_with_users() -> Server {
    // It tells the clients its address, so the port must be known before
    let port = TcpListener::bind("127.0.0.1:0").and_then(|listener| listener.local_addr());
    let port = port.expect("a free port").port();
    let cluster = format!(
        "namespaces: [{{name: default, initialShardCount: 2, replicationFactor: 1}}, \
                      {{name: users, initialShardCount: 3, replicationFactor: 1}}]\n\
         servers: [{{public: \"127.0.0.1:{port}\", internal: \"localhost:6649\"}}]\n"
    );
    // Without a coordinator, a server that starts again has no leaders
    let run = "coordinate --conf /test/cluster.yaml --internal-addr 0.0.0.0:6652 \
               --metrics-addr 0.0.0.0:8081 & exec oxia server";
    start(&format!("{COORDINATE}{run}"), &[("/test/cluster.yaml", cluster)], port)
}

/// Runs a script in a container with Oxia and these files, and waits until a server has started.
/// It listens at that port of this machine, or at any free one for 0.
pub(crate) fn start(run: &str, files: &[(&str, String)], host_port: u16) -> Server {
    check_docker();
    let name = format!("ouroblob-test-oxia-{}", Uuid::new_v4());
    let remover = remove_at_exit(&name);
    let mut image = GenericImage::new(IMAGE, VERSION)
        .with_wait_for(WaitFor::message_on_either_std("Started Grpc server"))
        .with_container_name(name)
        .with_cmd(["bash", "-c", run])
        .with_mapped_port(host_port, PORT.tcp());
    for (path, content) in files {
        image = image.with_copy_to(*path, content.clone().into_bytes());
    }
    let container = image
        .with_host_config_modifier(|host| {
            for port in host.port_bindings.iter_mut().flatten().flat_map(|(_, ports)| ports).flatten() {
                port.host_ip = Some("127.0.0.1".to_owned());
            }
        })
        .start()
        .unwrap_or_else(|error| panic!("can't start {IMAGE}:{VERSION} in Docker: {error}"));
    let port = container.get_host_port_ipv4(PORT).expect("the port is mapped");
    Server { address: format!("127.0.0.1:{port}"), container, _remover: remover }
}

pub(crate) fn last_lines(container: &str) -> String {
    let logs = Command::new("docker").args(["logs", "--timestamps", "--tail", "200", container]).output();
    let logs = logs.expect("can run docker");
    [logs.stdout, logs.stderr].map(|text| String::from_utf8_lossy(&text).into_owned()).concat()
}

pub(crate) fn check_docker() {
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
pub(crate) fn remove_at_exit(name: &str) -> Child {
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
