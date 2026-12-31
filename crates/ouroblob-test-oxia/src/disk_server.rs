use std::io::Write;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::thread::sleep;
use std::time::Duration;
use std::time::Instant;

use uuid::Uuid;

use crate::server::IMAGE;
use crate::server::PORT;
use crate::server::VERSION;
use crate::server::check_docker;
use crate::server::remove_at_exit;

const PATIENCE: Duration = Duration::from_secs(60);

/// An Oxia server that only one test uses, and whose disk can be copied and put back.
pub struct DiskServer {
    name: String,
    port: String,
    _remover: Child,
}

impl DiskServer {
    /// Starts one with an empty disk.
    ///
    /// # Panics
    ///
    /// When it can't be started, such as on a machine without Docker.
    pub fn start() -> Self {
        check_docker();
        Self::start_with("0", None)
    }

    /// Returns its address.
    pub fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// Returns a copy of its disk from one moment, while it works.
    ///
    /// # Panics
    ///
    /// When Docker fails.
    pub fn snapshot(&self) -> Vec<u8> {
        docker(&["pause", &self.name], None);
        let disk = docker(&["cp", "--archive", &format!("{}:/disk", self.name), "-"], None);
        docker(&["unpause", &self.name], None);
        disk
    }

    /// Kills it, and starts another one with that disk at the same address.
    ///
    /// # Panics
    ///
    /// When Docker fails.
    pub fn restore(&mut self, snapshot: &[u8]) {
        docker(&["rm", "--force", "--volumes", &self.name], None);
        *self = Self::start_with(&self.port, Some(snapshot));
    }

    #[allow(clippy::disallowed_methods, reason = "a test may block its thread")]
    fn start_with(port: &str, disk: Option<&[u8]>) -> Self {
        let name = format!("ouroblob-test-oxia-{}", Uuid::new_v4());
        let remover = remove_at_exit(&name);
        let (port, image) = (format!("127.0.0.1:{port}:{PORT}"), format!("{IMAGE}:{VERSION}"));
        let oxia = ["oxia", "standalone", "--shards=4", "--data-dir=/disk/db", "--wal-dir=/disk/wal"];
        docker(&[&["create", "--name", &name, "-p", &port, &image][..], &oxia].concat(), None);
        if let Some(disk) = disk {
            docker(&["cp", "--archive", "-", &format!("{name}:/")], Some(disk));
        }
        docker(&["start", &name], None);
        let end = Instant::now() + PATIENCE;
        loop {
            let logs = Command::new("docker").args(["logs", &name]).output().expect("can run docker");
            let logs = [logs.stdout, logs.stderr].map(|text| String::from_utf8_lossy(&text).into_owned());
            if logs.concat().contains("Started Grpc server") {
                break;
            }
            assert!(Instant::now() < end, "Oxia doesn't start: {logs:?}");
            sleep(Duration::from_millis(100));
        }
        let mapped = String::from_utf8_lossy(&docker(&["port", &name, &PORT.to_string()], None)).into_owned();
        let port = mapped.trim().rsplit(':').next().expect("it has a port").to_owned();
        Self { name, port, _remover: remover }
    }
}

/// Runs a command of Docker with that input, and returns what it says.
fn docker(arguments: &[&str], input: Option<&[u8]>) -> Vec<u8> {
    let mut command = Command::new("docker");
    command.args(arguments).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().expect("can run docker");
    // It ends when this is dropped
    child.stdin.take().expect("it is piped").write_all(input.unwrap_or_default()).expect("it reads all");
    let output = child.wait_with_output().expect("it ends");
    assert!(output.status.success(), "{arguments:?}: {}", String::from_utf8_lossy(&output.stderr));
    output.stdout
}
