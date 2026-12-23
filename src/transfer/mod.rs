//! The transfer protocol: one implementation for push and pull over every transport.

pub mod coordinator;
pub mod delta;
pub mod framing;
pub mod inline;
pub mod pull;
pub mod push;
pub mod receiver;
pub mod sender;
