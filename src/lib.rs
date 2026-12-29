#![feature(mpmc_channel)]
#![cfg_attr(feature = "data_rate", feature(generic_atomic))]

mod coder;
pub mod events;
pub mod iroh_res;
pub mod message;
pub mod plugin;
pub mod runtime;
#[cfg(feature = "steam")]
pub mod steam;
pub use bitcode;
pub use iroh;
#[cfg(not(target_family = "wasm"))]
pub use tokio;
#[cfg(target_family = "wasm")]
pub use tokio_with_wasm as tokio;
