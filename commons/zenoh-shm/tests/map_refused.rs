//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//
//! A map that is refused gives the caller's chunk back to the backend, since no buffer will
//! own it (BER-2489). `ShmProvider::map` returned early, keeping the chunk, when its length
//! was zero or when `alloc_resources` failed; both now take one release arm, which a zero
//! length reaches here.

use zenoh_core::Wait;
use zenoh_shm::api::{
    protocol_implementations::posix::posix_shm_provider_backend_binary_heap::PosixShmProviderBackendBinaryHeap,
    provider::{
        memory_layout::MemoryLayout, shm_provider::ShmProviderBuilder,
        shm_provider_backend::ShmProviderBackend,
    },
};

#[test]
fn a_refused_map_gives_the_chunk_back_to_the_backend() {
    let backend = PosixShmProviderBackendBinaryHeap::builder(64 * 1024)
        .wait()
        .expect("a posix backend");
    let provider = ShmProviderBuilder::backend(backend).wait();
    let layout = MemoryLayout::try_from(1024_usize).expect("a valid layout");
    let free = provider.backend().available();

    let chunk = provider.backend().alloc(&layout).expect("a chunk");
    assert!(
        provider.backend().available() < free,
        "THE CONTROL: an allocated chunk is held"
    );
    assert!(provider.map(chunk, 0).is_err(), "a zero length is refused");
    assert_eq!(
        provider.backend().available(),
        free,
        "and the refused chunk is back with the backend"
    );

    let chunk = provider.backend().alloc(&layout).expect("a chunk");
    let buffer = provider
        .map(chunk, 1024)
        .expect("THE CONTROL: a map that succeeds");
    assert!(
        provider.backend().available() < free,
        "keeps its chunk, owned by the buffer"
    );
    drop(buffer);
}
