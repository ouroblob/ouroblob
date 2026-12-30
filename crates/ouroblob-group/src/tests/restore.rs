use std::cell::RefCell;
use std::future::pending;
use std::io;
use std::time::Instant;

use super::*;
use crate::encoder::Encoder;

/// What a volume does when it is read.
#[derive(Clone, Copy, PartialEq)]
enum State {
    Works,
    Fails,
    Hangs,
    IsCutOff,
}

/// Volumes in memory. Notes which are read.
struct Memory {
    volumes: Vec<(Vec<u8>, State)>,
    read: RefCell<Vec<usize>>,
}

impl Memory {
    /// Makes a group whose volumes with data have these lengths. They all work.
    fn new(scheme: Scheme, lens: &[usize]) -> Self {
        let mut rng = fastrand::Rng::with_seed(3);
        let mut volumes: Vec<Vec<u8>> =
            lens.iter().map(|len| (0..*len).map(|_| rng.u8(..)).collect()).collect();
        let pieces: Vec<&[u8]> = volumes.iter().map(Vec::as_slice).collect();
        let parity = Encoder::new(scheme).encode(&pieces).expect("encodes");
        volumes.extend(parity);
        let volumes = volumes.into_iter().map(|volume| (volume, State::Works)).collect();
        Self { volumes, read: RefCell::default() }
    }

    fn with(mut self, state: State, volumes: &[usize]) -> Self {
        volumes.iter().for_each(|volume| self.volumes[*volume].1 = state);
        self
    }

    fn range(&self, volume: usize, range: Range<u64>) -> Vec<u8> {
        let byte = |at| self.volumes[volume].0.get(at as usize).copied().unwrap_or(0);
        range.map(byte).collect()
    }
}

impl VolumeSource for Memory {
    type Error = io::Error;

    async fn read(&self, volume: usize, range: Range<u64>) -> Result<Bytes, io::Error> {
        self.read.borrow_mut().push(volume);
        let mut bytes = self.range(volume, range);
        match self.volumes[volume].1 {
            State::Works => {}
            State::Fails => return Err(io::Error::other("its disk is gone")),
            State::Hangs => pending().await,
            State::IsCutOff => bytes.truncate(1),
        }
        Ok(bytes.into())
    }
}

fn scheme(data: usize, parity: usize) -> Scheme {
    Scheme::new(data, parity).expect("it is valid")
}

#[compio::test]
async fn test_ranges_of_every_volume_come_back() {
    let scheme = scheme(3, 2);
    let source = Memory::new(scheme, &[100, 0, 37]);
    for lost in 0..5 {
        for range in [0..100, 36..38, 99..101, 200..210, 5..5] {
            let restored = restore(&source, scheme, lost, range.clone()).await.expect("restores");
            assert_eq!(restored, source.range(lost, range));
        }
    }
}

#[compio::test]
async fn test_it_reads_no_more_volumes_than_it_needs() {
    let scheme = scheme(3, 2);
    let source = Memory::new(scheme, &[9; 3]);
    restore(&source, scheme, 1, 0..9).await.expect("restores");
    assert_eq!(*source.read.borrow(), [0, 2, 3]);
}

#[compio::test]
async fn test_others_replace_those_that_fail_or_hang() {
    let scheme = scheme(4, 3);
    for state in [State::Fails, State::Hangs, State::IsCutOff] {
        let source = Memory::new(scheme, &[50, 60, 70, 80]).with(state, &[0, 3]);
        let start = Instant::now();
        let restored = restore(&source, scheme, 2, 10..75).await.expect("restores");
        assert_eq!(restored, source.range(2, 10..75));
        // Only one that hangs costs time
        assert_eq!(start.elapsed() >= PATIENCE, state == State::Hangs);
    }
}

#[compio::test]
async fn test_too_few_volumes_are_an_error_that_says_why() {
    let scheme = scheme(2, 1);
    let source = Memory::new(scheme, &[5, 5]).with(State::Fails, &[1]);
    let error = restore(&source, scheme, 0, 0..5).await.expect_err("one is missing");
    assert_eq!(
        error.to_string(),
        "only 1 of the 2 volumes that it takes can be read: volume 1: its disk is gone"
    );
}

#[compio::test]
async fn test_wrong_arguments_are_refused() {
    let scheme = scheme(2, 1);
    let source = Memory::new(scheme, &[5, 5]);
    #[expect(clippy::reversed_empty_ranges, reason = "it is wrong on purpose")]
    for (lost, range) in [(3, 0..5), (0, 5..4)] {
        let result = restore(&source, scheme, lost, range).await;
        assert!(matches!(result, Err(Error::InvalidArgument { .. })));
    }
}
