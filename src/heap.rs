//! Process RSS hygiene without external allocator dependencies.
//!
//! - On macOS, `Direct` routes allocations `>= 32 KiB` (with alignment `<= page size`)
//!   directly through `mmap`/`munmap`, bypassing Apple's medium malloc zone which retains
//!   freed pages in RSS. Smaller allocations go straight to `std::alloc::System`.
//! - On Linux glibc, `trim()` calls `malloc_trim(0)` after large short-lived parses (such
//!   as `models.dev` catalog refreshes) to return freed arena pages to the OS.

#[cfg(target_os = "macos")]
pub use macos::Direct;

#[cfg(target_os = "macos")]
mod macos {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::ffi::{c_int, c_long, c_void};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Minimum size routed directly to `mmap`/`munmap` (Apple's medium malloc zone threshold).
    pub const DIRECT_FROM: usize = 32 * 1024;

    const PROT_READ: c_int = 0x1;
    const PROT_WRITE: c_int = 0x2;
    const MAP_PRIVATE: c_int = 0x2;
    const MAP_ANON: c_int = 0x1000;
    const SC_PAGESIZE: c_int = 29;
    const MAP_FAILED: *mut c_void = !0usize as *mut c_void;

    unsafe extern "C" {
        fn sysconf(name: c_int) -> c_long;
        fn mmap(
            addr: *mut c_void,
            len: usize,
            prot: c_int,
            flags: c_int,
            fd: c_int,
            offset: i64,
        ) -> *mut c_void;
        fn munmap(addr: *mut c_void, len: usize) -> c_int;
    }

    #[derive(Debug, Clone, Copy, Default)]
    pub struct Direct;

    static PAGE: AtomicUsize = AtomicUsize::new(0);

    pub(crate) fn page() -> usize {
        match PAGE.load(Ordering::Relaxed) {
            0 => {
                // SAFETY: `sysconf(_SC_PAGESIZE)` is a read-only POSIX query with no pointer arguments.
                let asked = unsafe { sysconf(SC_PAGESIZE) };
                let size = usize::try_from(asked)
                    .ok()
                    .filter(|&n| n > 0 && n.is_power_of_two())
                    .unwrap_or(16 * 1024);
                PAGE.store(size, Ordering::Relaxed);
                size
            }
            size => size,
        }
    }

    pub(crate) fn mapped(size: usize) -> Option<usize> {
        let p = page();
        size.checked_add(p - 1).map(|n| (n / p) * p)
    }

    #[inline]
    fn is_direct(layout: Layout) -> bool {
        layout.size() >= DIRECT_FROM && layout.align() <= page()
    }

    fn map(size: usize) -> *mut u8 {
        // SAFETY: Anonymous private `mmap` with `fd = -1` and `offset = 0` allocates fresh pages or returns `MAP_FAILED`.
        let ptr = unsafe {
            mmap(
                std::ptr::null_mut(),
                size,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANON,
                -1,
                0,
            )
        };
        if ptr == MAP_FAILED {
            std::ptr::null_mut()
        } else {
            ptr.cast()
        }
    }

    // SAFETY: Each allocation is deterministically routed solely by its `Layout`:
    // `size >= DIRECT_FROM && align <= page()` uses `mmap`/`munmap` (page-aligned, zero-filled);
    // all other layouts delegate directly to `System`. `realloc` copies and frees across route
    // or page-count transitions.
    unsafe impl GlobalAlloc for Direct {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            if is_direct(layout) {
                return map(layout.size());
            }
            // SAFETY: Non-direct layouts are delegated unchanged to `System::alloc`, which honors the `GlobalAlloc` contract.
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            if is_direct(layout) {
                // Fresh anonymous mappings from the kernel are already zero-filled.
                return map(layout.size());
            }
            // SAFETY: Non-direct layouts are delegated unchanged to `System::alloc_zeroed`.
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            if is_direct(layout) {
                // SAFETY: `ptr` was returned by `map(layout.size())` for this exact direct `layout`.
                let _ = unsafe { munmap(ptr.cast(), layout.size()) };
                return;
            }
            // SAFETY: `ptr` was allocated by `System` with `layout` because `is_direct(layout)` is false.
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            // SAFETY: `GlobalAlloc::realloc` guarantees `new_size` and `layout.align()` form a valid `Layout`.
            let new_layout = unsafe { Layout::from_size_align_unchecked(new_size, layout.align()) };
            match (is_direct(layout), is_direct(new_layout)) {
                (false, false) => {
                    // SAFETY: Both old and new layouts belong to `System`, and caller upholds `GlobalAlloc::realloc`.
                    unsafe { System.realloc(ptr, layout, new_size) }
                }
                (true, true) if mapped(layout.size()) == mapped(new_size) => ptr,
                _ => {
                    // SAFETY: `new_layout` is valid per `GlobalAlloc::realloc` preconditions.
                    let new_ptr = unsafe { self.alloc(new_layout) };
                    if !new_ptr.is_null() {
                        // SAFETY: `ptr` and `new_ptr` are distinct live allocations of at least `layout.size().min(new_size)` bytes.
                        unsafe {
                            std::ptr::copy_nonoverlapping(
                                ptr,
                                new_ptr,
                                layout.size().min(new_size),
                            );
                            self.dealloc(ptr, layout);
                        }
                    }
                    new_ptr
                }
            }
        }
    }
}

/// Hint the C allocator to return unused heap pages to the OS after large temporary bursts.
pub fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        unsafe extern "C" {
            fn malloc_trim(pad: usize) -> std::ffi::c_int;
        }
        // SAFETY: `malloc_trim(0)` is a thread-safe glibc hint with no pointer arguments.
        unsafe {
            let _ = malloc_trim(0);
        }
    }
}
