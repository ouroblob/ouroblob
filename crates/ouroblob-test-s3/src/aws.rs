use std::io::Read;
use std::process::Child;
use std::process::ChildStdin;
use std::process::Command;
use std::process::Stdio;

const IMAGE: &str = "amazon/aws-cli:2.44.10";
/// The key that the server must accept.
pub const ACCESS_KEY: &str = "key";
/// The secret that belongs to [`ACCESS_KEY`].
pub const SECRET_KEY: &str = "secret/key+1";

/// What the scripts need that the image doesn't have.
const PRELUDE: &str = r#"same() { [ "$(sha256sum < $1)" = "$(sha256sum < $2)" ]; }"#;

/// A container with the AWS command line, which knows nothing of the server but its address
/// and the keys.
pub struct Aws {
    endpoint: String,
    name: String,
    container: Child,
    /// The container ends with it, and so with this process, however that ends.
    _input: ChildStdin,
}

impl Aws {
    /// Starts it, for a server at an address such as `127.0.0.1:9000`.
    ///
    /// # Panics
    ///
    /// When the container can't be started, such as on a machine without Docker.
    pub fn start(address: &str) -> Self {
        let name = format!("ouroblob-test-s3-{}", address.replace([':', '.'], "-"));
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
        Self { endpoint: format!("http://{address}"), name, container, _input: input }
    }

    /// Runs a script in the container, and returns what it writes.
    ///
    /// # Panics
    ///
    /// When a command fails.
    pub fn run(&self, script: &str) -> String {
        let (is_success, output, error) = self.try_run(script);
        assert!(is_success, "{script}\n{output}{error}");
        output
    }

    /// Runs a script that fails, and returns the error.
    ///
    /// # Panics
    ///
    /// When all of it works.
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
            .args(["--env", &format!("AWS_ENDPOINT_URL={}", self.endpoint)])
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
