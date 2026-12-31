use std::cell::Ref;
use std::cell::RefCell;
use std::fs;
use std::io::BufRead;
use std::io::BufReader;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use rustix::process::Pid;
use rustix::process::Signal;
use rustix::process::kill_process;
use tempfile::TempDir;

/// Enough for everything that a node does, on a slow machine too.
const PATIENCE: Duration = Duration::from_secs(60);

/// The program, without what the environment says about its logs.
pub fn program() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ouroblob"));
    command.env_remove("RUST_LOG");
    command
}

/// A process that runs a node, a gateway or a compactor. It is killed when this is dropped.
pub struct Node {
    child: Child,
    logs: Receiver<String>,
    lines: RefCell<Vec<String>>,
    /// It is in a directory that goes away with this.
    config: (TempDir, PathBuf),
}

impl Node {
    /// Starts a node with that config.
    pub fn start(config: &str) -> Self {
        Self::start_as(program(), config)
    }

    /// Starts a gateway with that config.
    pub fn start_gateway(config: &str) -> Self {
        Self::run(program(), "gateway", config)
    }

    /// Starts a compactor with that config.
    pub fn start_compactor(config: &str) -> Self {
        Self::run(program(), "compactor", config)
    }

    /// Starts a node with that config, as `program`.
    pub fn start_as(program: Command, config: &str) -> Self {
        Self::run(program, "node", config)
    }

    /// Starts that part of a cluster with that config, as `program`.
    pub fn run(mut program: Command, what: &str, config: &str) -> Self {
        let temp = tempfile::tempdir().expect("a temporary directory");
        let path = temp.path().join(format!("{what}.toml"));
        fs::write(&path, config).expect("writes the config");
        let mut child =
            program.arg(what).arg(&path).stderr(Stdio::piped()).spawn().expect("starts the program");
        let stderr = BufReader::new(child.stderr.take().expect("it is piped"));
        let (sender, logs) = mpsc::channel();
        thread::spawn(move || stderr.lines().map_while(Result::ok).try_for_each(|line| sender.send(line)));
        Self { child, logs, lines: RefCell::default(), config: (temp, path) }
    }

    /// Writes another config for the process that runs.
    pub fn rewrite(&self, config: &str) {
        fs::write(&self.config.1, config).expect("writes the config");
    }

    /// Waits for the next line of the logs that has `text` in it.
    pub fn wait_for(&self, text: &str) -> String {
        let end = Instant::now() + PATIENCE;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            let line = self.logs.recv_timeout(left).unwrap_or_else(|_| panic!("no {text:?} in the logs"));
            eprintln!("{line}");
            if line.contains(text) {
                return line;
            }
        }
    }

    #[allow(dead_code, reason = "only the test of upgrades uses it")]
    /// Returns what it has written since the last time that somebody asked.
    pub fn news(&self) -> String {
        self.logs.try_iter().map(|line| line + "\n").collect()
    }

    pub fn signal(&self, signal: Signal) {
        kill_process(Pid::from_child(&self.child), signal).expect("the process is there");
    }

    /// Whether the process has asked for as many open files as it may have.
    pub fn may_open_all_files(&self) -> bool {
        let limits = fs::read_to_string(format!("/proc/{}/limits", self.child.id())).expect("it runs");
        let files = limits.lines().find_map(|line| line.strip_prefix("Max open files")).expect("the limit");
        let mut values = files.split_whitespace();
        values.next() == values.next()
    }

    /// Returns how the process has ended, if it has.
    #[allow(dead_code, reason = "not all tests need it")]
    pub fn ended(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().expect("its status")
    }

    /// Returns all lines of the logs so far that nobody has waited for.
    #[allow(dead_code, reason = "not all tests need it")]
    pub fn lines(&self) -> Ref<'_, Vec<String>> {
        self.lines.borrow_mut().extend(self.logs.try_iter());
        self.lines.borrow()
    }

    /// Whether the process goes on.
    pub fn runs(&mut self) -> bool {
        self.child.try_wait().expect("its status").is_none()
    }

    /// Waits for the end of the process.
    pub fn exit(&mut self) -> ExitStatus {
        let end = Instant::now() + PATIENCE;
        while Instant::now() < end {
            if let Some(status) = self.child.try_wait().expect("its status") {
                return status;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("the process goes on");
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // Whether it has ended or not
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
