use std::time::Instant;

use compio::io::AsyncReadExt;

use super::*;

#[compio::test]
async fn test_nobody_waits_for_a_reader_that_is_slow() {
    static LINES: Lines = Lines::new();
    let (mut reader, output) = compio::fs::pipe::anonymous().await.expect("a pipe");
    compio::runtime::spawn(LINES.write_to(output)).detach();
    let line = [vec![b'x'; 1023], vec![b'\n']].concat();
    let since = Instant::now();
    for _ in 0..3 {
        // Far more than the pipe and the lines that wait can hold
        for _ in 0..10_000 {
            LINES.push(&line);
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(since.elapsed() < Duration::from_secs(5));
    let Waiting { bytes, left_out, .. } = *LINES.lock();
    assert!(bytes <= MAX_WAITING, "{bytes} bytes wait");
    assert!(left_out >= 20_000, "only {left_out} lines were left out");

    let read = async { reader.read_exact(vec![0; bytes]).await.expect("they are written").1 };
    let (read, ()) = futures_util::future::join(read, LINES.written()).await;
    assert!(read.chunks(1024).all(|read| read == line), "the lines are whole");
    assert_eq!(LINES.lock().bytes, 0);
}
