use std::time::Duration;
use std::time::Instant;

use compio::time::timeout;
use futures_util::future::join;
use futures_util::future::join_all;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::now_ms;

use crate::Compactor;
use crate::Error;
use crate::Nodes;

/// How far the clocks may be apart. Nodes take no calls either from those that are further.
const MAX_APART: Duration = Duration::from_secs(5 * 60);
/// How long it goes by what they have said, until it asks again.
const ASK_AGAIN: Duration = Duration::from_secs(30);
/// How long the store may take to say what its clock says.
const PATIENCE: Duration = Duration::from_secs(10);

/// What all clocks have said.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Agreed {
    at: Instant,
    /// The earliest of them, in milliseconds since 1970.
    ms: u64,
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Returns the time to go by when old data is deleted, in milliseconds since 1970. Nothing
    /// if the store has lost records. Nor if the clocks of this machine, of the store and of all nodes
    /// aren't about the same, or one of them doesn't answer: one that is wrong could make everything
    /// look old.
    pub(crate) async fn agreed_ms(&self) -> Option<u64> {
        // From here on, it doesn't matter what is done to the clock of this machine
        let passed = |agreed: Agreed| agreed.ms + agreed.at.elapsed().as_millis() as u64;
        if let Some(agreed) = self.agreed.get().filter(|agreed| agreed.at.elapsed() < ASK_AGAIN) {
            return Some(passed(agreed));
        }
        self.agreed.take();
        if let Err(error) = self.again.call(async || self.catalog.guards_check().await).await {
            self.note_problem();
            tracing::error!(%error, "no lifecycle rule deletes anything for now");
            return None;
        }
        let (at, own) = (Instant::now(), now_ms());
        let nodes = self.nodes.patient();
        let store = async {
            let said = timeout(PATIENCE, self.cluster.store_time()).await;
            said.unwrap_or_else(|_| Err(ouroblob_meta::Error::Unreachable("no answer".into())))
                .map_err(Error::Cluster)
        };
        let view = self.view();
        let nodes = view.nodes.iter().map(|node| node.id).map(|id| {
            let nodes = nodes.clone();
            async move { (format!("node {id}"), nodes.clock(id).await) }
        });
        let (store, mut said) = join(store, join_all(nodes)).await;
        let took = at.elapsed().as_millis() as u64;
        let has_nodes = !said.is_empty();
        said.push(("the store".to_owned(), store));
        if !has_nodes {
            tracing::error!("no node runs that could say what time it is, so nothing that is old is deleted");
        }
        let (mut ms, mut agree) = (own, has_nodes);
        let most = MAX_APART.as_millis() as u64;
        for (who, clock) in said {
            match clock {
                // It has said that at some time since this began
                Ok(clock) if clock.saturating_add(most) >= own && clock <= own + took + most => {
                    ms = ms.min(clock)
                }
                Ok(clock) => {
                    let ahead_s = (clock as i64 - own as i64) / 1000;
                    tracing::error!(
                        who,
                        ahead_s,
                        "its clock and that of this machine are apart, so nothing that is old is deleted"
                    );
                    agree = false;
                }
                Err(error) => {
                    tracing::error!(who, %error, "it doesn't say what time it is, so nothing that is old is deleted");
                    agree = false;
                }
            }
        }
        self.clocks_apart.set(!agree);
        if !agree {
            self.note_problem();
            return None;
        }
        let agreed = Agreed { at, ms };
        self.agreed.set(Some(agreed));
        Some(passed(agreed))
    }
}
