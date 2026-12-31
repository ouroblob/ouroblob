//! What an archive does with a gateway of ours, and with another S3 server.

use std::fs;
use std::ops::Range;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::thread::sleep;
use std::time::Duration;

use bytes::Bytes;
use ouroblob_archive::Bucket;
use ouroblob_archive::BucketOptions;
use ouroblob_archive::Error;
use ouroblob_archive::SharedKey;
use ouroblob_test_s3::ACCESS_KEY;
use ouroblob_test_s3::SECRET_KEY;
use rcgen::CertifiedKey;
use rcgen::generate_simple_self_signed;
use tempfile::TempDir;

use crate::cluster::Cluster;

const RUSTFS: &str =
    "rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620";

/// Another S3 server in a container, which is gone when this is dropped.
struct RustFs {
    port: u16,
    /// The certificate that it shows.
    certificate: String,
    remover: Child,
    _dir: TempDir,
}

impl RustFs {
    fn start() -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let CertifiedKey { cert, signing_key } =
            generate_simple_self_signed(["localhost".to_owned()]).expect("makes it");
        let key = signing_key.serialize_pem();
        fs::write(dir.path().join("rustfs_cert.pem"), cert.pem()).expect("writes it");
        fs::write(dir.path().join("rustfs_key.pem"), key).expect("writes it");
        let name = format!("ouroblob-test-rustfs-{}", std::process::id());
        // It is removed however this process ends: only then does the input of this end
        let remover = Command::new("sh")
            .args(["-c", "cat; docker rm --force --volumes \"$0\"", &name])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("can run a shell");
        let docker = |args: &[&str]| {
            let output = Command::new("docker").args(args).output().expect("runs docker");
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            String::from_utf8(output.stdout).expect("text")
        };
        let volume = format!("{}:/tls:ro", dir.path().display());
        let (access, secret) =
            (format!("RUSTFS_ACCESS_KEY={ACCESS_KEY}"), format!("RUSTFS_SECRET_KEY={SECRET_KEY}"));
        #[rustfmt::skip]
        docker(&[
            "run", "--detach", "--name", &name, "--user", "0", "--publish", "127.0.0.1::9000",
            "--volume", &volume, "--env", "RUSTFS_TLS_PATH=/tls", "--env", &access, "--env", &secret,
            "--env", "RUSTFS_ADDRESS=:9000", "--env", "RUSTFS_VOLUMES=/data",
            "--env", "RUSTFS_CONSOLE_ENABLE=false", "--env", "RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true", RUSTFS,
        ]);
        let port = docker(&["port", &name, "9000/tcp"]);
        let port = port.lines().next().and_then(|line| line.rsplit(':').next()?.parse().ok());
        Self { port: port.expect("a port"), certificate: cert.pem(), remover, _dir: dir }
    }
}

impl Drop for RustFs {
    fn drop(&mut self) {
        drop(self.remover.stdin.take());
        self.remover.wait().expect("it ends");
    }
}

/// Does all that an archive does. The bucket isn't there yet.
async fn check(options: BucketOptions) {
    let bucket = Bucket::new(options.clone()).await.expect("they are right");
    let missing = bucket.read("a", 0..1).await.expect_err("there is no bucket");
    assert!(matches!(&missing, Error::Refused { code, .. } if code == "NoSuchBucket"), "{missing}");
    // Without a name, this makes the bucket
    bucket.write("", Bytes::new()).await.expect("makes it");

    // A small object
    let data = |length: usize| (0..length).map(|index| (index % 251) as u8).collect::<Bytes>();
    bucket.write("v/1 +é", data(1000)).await.expect("writes");
    assert_eq!(bucket.length("v/1 +é").await, Ok(Some(1000)));
    let read = async |name, range: Range<u64>| bucket.read(name, range).await.expect("reads");
    assert_eq!(read("v/1 +é", 0..1000).await, data(1000));
    assert_eq!(read("v/1 +é", 10..20).await, data(20)[10..]);
    assert_eq!(read("v/1 +é", 990..2000).await, data(1000)[990..]);
    assert_eq!(read("v/1 +é", 1000..2000).await, "");
    assert_eq!(bucket.length("v/2").await, Ok(None));

    // One in parts
    let large = data(20_000_000);
    let mut upload = bucket.upload("v/2").await.expect("starts");
    for piece in large.chunks(3_000_000) {
        upload.write(large.slice_ref(piece)).await.expect("writes");
    }
    assert_eq!(bucket.length("v/2").await, Ok(None), "it isn't finished");
    assert_eq!(upload.finish().await, Ok(20_000_000));
    assert_eq!(bucket.length("v/2").await, Ok(Some(20_000_000)));
    // Over the end of a part
    assert!(read("v/2", 8_000_000..9_000_000).await == large[8_000_000..9_000_000]);
    assert!(read("v/2", 19_999_990..30_000_000).await == large[19_999_990..]);
    let empty = bucket.upload("v/3").await.expect("starts");
    assert_eq!(empty.finish().await, Ok(0));

    // Lists
    bucket.write("w", data(1)).await.expect("writes");
    let names = async |prefix, after| {
        let list = bucket.list(prefix, after).await.expect("lists");
        assert!(!list.has_more);
        assert!(
            list.objects.iter().all(|object| object.written.elapsed().is_ok_and(|age| age.as_secs() < 99))
        );
        list.objects.into_iter().map(|object| (object.name, object.length)).collect::<Vec<_>>()
    };
    let all = [("v/1 +é".to_owned(), 1000), ("v/2".to_owned(), 20_000_000), ("v/3".to_owned(), 0)];
    assert_eq!(names("v/", "").await, all);
    assert_eq!(names("v/", "v/2").await, all[2..]);

    // An upload that was left
    let mut upload = bucket.upload("v/4").await.expect("starts");
    upload.write(data(9 << 20)).await.expect("writes");
    drop(upload);
    let uploads = bucket.uploads("v/4").await.expect("lists").uploads;
    assert_eq!(uploads.len(), 1);
    for _ in 0..2 {
        bucket.upload_abort("v/4", &uploads[0].id).await.expect("aborts it, or it is gone");
    }
    assert_eq!(bucket.uploads("v/4").await.expect("lists").uploads, []);

    for (name, _) in all {
        bucket.delete(&name).await.expect("deletes");
        bucket.delete(&name).await.expect("it is gone already");
    }
    assert_eq!(names("v/", "").await, []);

    let key = SharedKey::new(ACCESS_KEY, "wrong");
    let wrong = BucketOptions { key: key.clone(), ..options };
    let wrong = Bucket::new(wrong).await.expect("nobody knows it yet");
    let error = wrong.write("a", Bytes::new()).await.expect_err("the key is wrong");
    assert!(matches!(&error, Error::Refused { status: 403, .. }), "{error}");
    // Until it gets the right one
    key.set(ACCESS_KEY, SECRET_KEY);
    wrong.write("a", Bytes::new()).await.expect("the key is right now");
}

#[compio::test]
async fn test_an_archive_on_our_own_gateway() {
    let Some(cluster) = Cluster::start(3) else { return };
    let endpoint = format!("http://{}", cluster.address);
    check(BucketOptions::new(endpoint, "archive", ACCESS_KEY, SECRET_KEY)).await;
}

#[compio::test]
async fn test_an_archive_on_another_server_with_tls() {
    let server = RustFs::start();
    let endpoint = format!("https://localhost:{}", server.port);
    let mut options = BucketOptions::new(endpoint, "archive", ACCESS_KEY, SECRET_KEY);
    options.ca = Some(server.certificate.clone().into());
    let bucket = Bucket::new(options.clone()).await.expect("they are right");
    for _ in 0..100 {
        if !matches!(bucket.length("a").await, Err(Error::Unavailable(_))) {
            break;
        }
        sleep(Duration::from_millis(100));
    }
    // Those that the system trusts have not signed it
    let strange = BucketOptions { ca: None, attempts: 1, ..options.clone() };
    if let Ok(strange) = Bucket::new(strange).await {
        let error = strange.length("a").await.expect_err("nobody trusts it");
        assert!(error.to_string().contains("certificate"), "{error}");
    }
    check(options).await;
}
