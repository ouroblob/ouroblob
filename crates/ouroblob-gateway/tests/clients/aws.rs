use std::io::Read;
use std::process::Child;
use std::process::ChildStdin;
use std::process::Command;
use std::process::Stdio;

use compio::runtime::Runtime;
use ouroblob_gateway::AccessKey;
use ouroblob_gateway::MemoryStore;
use ouroblob_gateway::Server;
use ouroblob_gateway::ServerOptions;

const IMAGE: &str = "amazon/aws-cli:2.44.10";
const ACCESS_KEY: &str = "key";
const SECRET_KEY: &str = "secret/key+1";

/// What the scripts need that the image doesn't have.
const PRELUDE: &str = r#"same() { [ "$(sha256sum < $1)" = "$(sha256sum < $2)" ]; }"#;

/// A gateway with a store in memory, and a container with the AWS command line.
pub struct Aws {
    _runtime: Runtime,
    server: Server,
    name: String,
    container: Child,
    /// The container ends with it, and so with this process, however that ends.
    _input: ChildStdin,
}

impl Aws {
    pub fn start() -> Self {
        let runtime = Runtime::new().expect("a runtime");
        let store = MemoryStore::new();
        let key = AccessKey { access_key: ACCESS_KEY.into(), secret_key: SECRET_KEY.into() };
        let mut options = ServerOptions::new(([127, 0, 0, 1], 0).into(), vec![key]);
        options.threads = 2.try_into().ok();
        let server =
            runtime.block_on(Server::start(options, async move || Ok(store.clone()))).expect("starts");
        let name = format!("ouroblob-test-aws-{}-{}", std::process::id(), server.address().port());
        // `cat` tells that it runs, and then waits for the end of its input
        let mut container = Command::new("docker")
            .args(["run", "--rm", "--interactive", "--network", "host", "--name", &name])
            .args(["--entrypoint", "sh", IMAGE, "-c", "echo; cat"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("can run `docker`");
        let mut output = container.stdout.take().expect("it is piped");
        output.read_exact(&mut [0]).expect("Docker can start a container");
        let input = container.stdin.take().expect("it is piped");
        Self { _runtime: runtime, server, name, container, _input: input }
    }

    /// Runs a script in the container, and returns what it writes. If a command fails,
    /// this panics.
    pub fn run(&self, script: &str) -> String {
        let (is_success, output, error) = self.try_run(script);
        assert!(is_success, "{script}\n{output}{error}");
        output
    }

    /// Runs a script that fails, and returns the error.
    pub fn run_wrong(&self, script: &str) -> String {
        let (is_success, output, error) = self.try_run(script);
        assert!(!is_success, "it should fail: {script}\n{output}{error}");
        error
    }

    fn try_run(&self, script: &str) -> (bool, String, String) {
        let output = Command::new("docker")
            .args(["exec", "--workdir", "/tmp"])
            // Otherwise it looks for the region where there is nothing, which takes long
            .args(["--env", "AWS_EC2_METADATA_DISABLED=true"])
            .args(["--env", &format!("AWS_ACCESS_KEY_ID={ACCESS_KEY}")])
            .args(["--env", &format!("AWS_SECRET_ACCESS_KEY={SECRET_KEY}")])
            .args(["--env", &format!("AWS_ENDPOINT_URL=http://{}", self.server.address())])
            .args([&self.name, "sh", "-euc", &format!("{PRELUDE}\n{script}")])
            .output()
            .expect("can run `docker`");
        let text = |bytes| String::from_utf8(bytes).expect("text");
        (output.status.success(), text(output.stdout).trim().to_owned(), text(output.stderr))
    }
}

impl Drop for Aws {
    fn drop(&mut self) {
        // Its input ends with this, and it is removed then
        let _ = self.container.try_wait();
    }
}
