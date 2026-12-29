#![allow(clippy::shadow_reuse)]
use crate::iroh_res::{Compression, IrohResource};
use crate::runtime::Runtime;
use bevy_ecs::resource::Resource;
use bevy_ecs::system::{Res, SystemParam};
use bitcode::{DecodeOwned, Encode};
use iroh::EndpointId;
#[derive(SystemParam)]
pub struct Net<'w, T: P2PMessage> {
    pub iroh: Option<Res<'w, IrohResource<T>>>,
    pub runtime: Res<'w, Runtime>,
}
impl<T: P2PMessage> Net<'_, T> {
    pub fn send(&self, peer: EndpointId, compression: Compression, message: T) {
        if let Some(ir) = &self.iroh {
            let iroh = ir.inner.clone();
            self.runtime.spawn(async move {
                iroh.lock().await.send(peer, compression, &message).await;
            });
        }
    }
    pub fn broadcast(&self, compression: Compression, message: T) {
        if let Some(ir) = &self.iroh {
            let iroh = ir.inner.clone();
            self.runtime.spawn(async move {
                iroh.lock().await.broadcast(compression, &message).await;
            });
        }
    }
}
#[derive(Resource)]
pub struct Messages<T: P2PMessage> {
    pub messages: Vec<Message<T>>,
}
pub struct Message<T: P2PMessage> {
    pub peer: EndpointId,
    pub message: T,
}
impl<T: P2PMessage> Default for Messages<T> {
    fn default() -> Self {
        Self {
            messages: Vec::new(),
        }
    }
}
pub trait P2PMessage: Send + Sync + Encode + DecodeOwned + 'static {}
impl<T: Send + Sync + Encode + DecodeOwned + 'static> P2PMessage for T {}
