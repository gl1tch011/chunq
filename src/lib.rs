//! Core library exports for Chunq.
//!
//! Kept completely decoupled from the CLI so GUI frontends (e.g. Tauri or egui)
//! can directly embed [`sender::run_sender`] and [`receiver::run_receiver`] and
//! subscribe to [`transfer::TransferEvent`].

pub mod protocol;
pub mod receiver;
pub mod sender;
pub mod transfer;
pub mod updater;
