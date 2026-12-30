//! Counts what each thread has allocated.
#![allow(unsafe_code, reason = "an allocator can't be written without it")]

use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::cell::Cell;

struct Counting;

#[global_allocator]
static ALLOCATOR: Counting = Counting;

thread_local! {
    /// The bytes that are allocated now, and the most that there were.
    static BYTES: Cell<(i64, i64)> = const { Cell::new((0, 0)) };
}

fn count(bytes: i64) {
    // It is gone at the end of a thread
    let _ = BYTES.try_with(|all| {
        let now = all.get().0 + bytes;
        all.set((now, all.get().1.max(now)));
    });
}

// SAFETY: it only hands everything on to the system.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as i64);
        // SAFETY: the caller keeps the rules.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as i64);
        // SAFETY: the caller keeps the rules.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, place: *mut u8, layout: Layout) {
        count(-(layout.size() as i64));
        // SAFETY: the caller keeps the rules.
        unsafe { System.dealloc(place, layout) }
    }

    unsafe fn realloc(&self, place: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(size as i64 - layout.size() as i64);
        // SAFETY: the caller keeps the rules.
        unsafe { System.realloc(place, layout, size) }
    }
}

/// Forgets the most that this thread had, and returns what it has now.
pub(crate) fn start() -> i64 {
    let (now, _) = BYTES.get();
    BYTES.set((now, now));
    now
}

/// Returns the most that this thread has had since the start.
pub(crate) fn most() -> i64 {
    BYTES.get().1
}
