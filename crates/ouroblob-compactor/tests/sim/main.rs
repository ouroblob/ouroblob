//! The compactor next to nodes with real shelves, and clients that write, read and
//! delete, in the simulator.
#![cfg(compio_sim)]

mod archive;
mod bad_disk;
mod bad_node;
mod bad_store;
mod check;
mod client;
mod clocks;
mod compare;
mod drain;
mod free;
mod full;
mod group;
mod group_steps;
mod long_round;
mod losses;
mod lost_shard;
mod many_losses;
mod moved_disk;
mod node;
mod nodes;
mod number_reuse;
mod other_chunk;
mod power_cut;
mod quiet;
mod repair;
mod scatter;
mod scene;
mod spread;
mod told;
mod unfreed;
mod values;
mod walk;
mod zones;
