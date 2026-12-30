use super::*;

/// In memory, and in the simulator.
mod memory {
    use std::cell::Cell;

    use ouroblob_meta::MemoryStore;

    use super::*;
    use crate::catalog::tests::Store;
    use crate::catalog::tests::catalog_tests;

    #[derive(Default)]
    struct InMemory {
        store: MemoryStore,
        last: Cell<u64>,
    }

    impl Store for InMemory {
        type Catalog = MemoryCatalog;

        async fn join(&self) -> MemoryCatalog {
            RecordCatalog::new(self.store.connect())
        }

        fn unique(&self) -> u64 {
            self.last.set(self.last.get() + 1);
            self.last.get()
        }
    }

    catalog_tests! {
        InMemory::default(),
        #[cfg_attr(compio_sim, compio_sim::test)]
        #[cfg_attr(not(compio_sim), compio::test)]
    }
}

/// They need Docker, for an Oxia server.
#[cfg(not(compio_sim))]
mod oxia {
    use ouroblob_meta::OxiaOptions;

    use super::*;
    use crate::catalog::tests::Store;
    use crate::catalog::tests::catalog_tests;

    /// The server that the tests share.
    struct InOxia;

    impl Store for InOxia {
        type Catalog = OxiaCatalog;

        async fn join(&self) -> OxiaCatalog {
            let address = ouroblob_test_oxia::address();
            // The only namespace of a standalone server
            let options = OxiaOptions { namespace: "default".into(), ..OxiaOptions::new(address) };
            RecordCatalog::new(OxiaMeta::connect(options).await.expect("connects"))
        }

        fn unique(&self) -> u64 {
            Uuid::new_v4().as_u64_pair().0
        }
    }

    catalog_tests! {
        InOxia,
        #[compio::test]
    }
}
