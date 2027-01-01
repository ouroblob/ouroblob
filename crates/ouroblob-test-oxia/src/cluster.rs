use std::net::TcpListener;
use std::process::Child;
use std::process::Command;

use uuid::Uuid;

use crate::server::COORDINATE;
use crate::server::IMAGE;
use crate::server::VERSION;
use crate::server::check_docker;
use crate::server::last_lines;
use crate::server::remove_at_exit;

/// How many servers there are, each of which has all shards.
const SERVERS: usize = 3;

/// Starts a coordinator, and each server again some seconds after it has ended.
const RUN: &str = r#"
printf '%s' "$CLUSTER" > /cluster.yaml
coordinate --conf /cluster.yaml --internal-addr 0.0.0.0:6652 --metrics-addr 0.0.0.0:8081 &
for i in 0 1 2; do
    while :; do
        oxia server -p "0.0.0.0:700$i" -i "0.0.0.0:710$i" -m "0.0.0.0:720$i" \
            --data-dir "/data$i/db" --wal-dir "/data$i/wal" &
        echo $! > "/pid$i"
        wait $!
        sleep $((RANDOM % 5))
    done &
done
wait
"#;

/// Three Oxia servers with the namespaces `default` and `users`. Each shard has a leader, and another
/// server takes its place when it is gone. They are in one container, which goes away with this.
pub struct OxiaCluster {
    name: String,
    addresses: Vec<String>,
    _remover: Child,
}

impl OxiaCluster {
    /// Starts one. It takes a moment until it has leaders.
    ///
    /// # Panics
    ///
    /// When it can't be started, such as on a machine without Docker.
    pub fn start() -> Self {
        check_docker();
        // They tell the clients their addresses, so the ports must be known before
        let listeners: Vec<_> =
            (0..SERVERS).map(|_| TcpListener::bind("127.0.0.1:0").expect("a free port")).collect();
        let addresses =
            listeners.iter().map(|listener| listener.local_addr().expect("it is bound").to_string());
        let addresses: Vec<_> = addresses.collect();
        drop(listeners);
        let servers = addresses.iter().enumerate();
        let servers =
            servers.map(|(at, public)| format!("{{public: \"{public}\", internal: \"localhost:710{at}\"}}"));
        let cluster = format!(
            "namespaces: [{{name: default, initialShardCount: 2, replicationFactor: 3}}, \
                          {{name: users, initialShardCount: 3, replicationFactor: 3}}]\n\
             servers: [{}]\n",
            servers.collect::<Vec<_>>().join(", ")
        );
        let name = format!("ouroblob-test-oxia-{}", Uuid::new_v4());
        let remover = remove_at_exit(&name);
        let mut command = Command::new("docker");
        command.args(["run", "--detach", "--name", &name, "--env", &format!("CLUSTER={cluster}")]);
        for (at, public) in addresses.iter().enumerate() {
            command.args(["--publish", &format!("{public}:700{at}")]);
        }
        let output = command
            .args([&format!("{IMAGE}:{VERSION}"), "bash", "-c", &format!("{COORDINATE}{RUN}")])
            .output();
        let output = output.expect("can run docker");
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        Self { name, addresses, _remover: remover }
    }

    /// Returns the addresses of the servers. Each knows the others.
    pub fn addresses(&self) -> &[String] {
        &self.addresses
    }

    /// Returns how often shards of `users` have got a leader so far, also the first one.
    ///
    /// # Panics
    ///
    /// When Docker can't be run.
    pub fn elections(&self) -> usize {
        let logs = Command::new("docker").args(["logs", &self.name]).output().expect("can run docker");
        let logs = [logs.stdout, logs.stderr].map(|text| String::from_utf8_lossy(&text).into_owned());
        let lines = logs.iter().flat_map(|text| text.lines());
        lines.filter(|line| line.contains("Elected new leader") && line.contains("users")).count()
    }

    /// Returns the last lines of the logs of all servers.
    ///
    /// # Panics
    ///
    /// When Docker can't be run.
    pub fn last_lines(&self) -> String {
        last_lines(&self.name)
    }

    /// Sends a signal to a server, such as `KILL`, `TERM`, `STOP` or `CONT`. One that ends is started
    /// again after up to four seconds. Nothing happens while it is away.
    ///
    /// # Panics
    ///
    /// When Docker can't be run.
    pub fn signal(&self, server: usize, signal: &str) {
        let kill = format!("kill -{signal} $(cat /pid{server})");
        let done = Command::new("docker").args(["exec", &self.name, "bash", "-c", &kill]).output();
        done.expect("can run docker");
    }

    /// Lets the coordinator end and start again, which then looks at the leaders of all shards, and
    /// elects others for those that have none.
    ///
    /// # Panics
    ///
    /// When Docker can't be run.
    pub fn restart_coordinator(&self) {
        let kill = ["exec", &self.name, "bash", "-c", "kill -TERM $(cat /coordinator)"];
        Command::new("docker").args(kill).output().expect("can run docker");
    }
}
