use crate::iroh_res::{IrohResource, on_bind, on_connect, on_unbind, receive_messages};
use crate::message::{Messages, P2PMessage};
use crate::runtime::{Runtime, run_tasks};
use bevy_app::{App, AppExit, FixedFirst, FixedPreUpdate, Plugin, Update};
use bevy_ecs::message::PopulatedMessageReader;
use bevy_ecs::system::Res;
use std::marker::PhantomData;

#[cfg(feature = "steam")]
pub struct P2PPlugin<T: P2PMessage> {
    pub id: u32,
    phantom: PhantomData<T>,
}
#[cfg(not(feature = "steam"))]
pub struct P2PPlugin<T: P2PMessage> {
    phantom: PhantomData<T>,
}
impl<T: P2PMessage> P2PPlugin<T> {
    #[allow(clippy::new_without_default)]
    #[must_use]
    pub fn new(#[cfg(feature = "steam")] id: u32) -> Self {
        Self {
            #[cfg(feature = "steam")]
            id,
            phantom: PhantomData,
        }
    }
}
impl<T: P2PMessage> Plugin for P2PPlugin<T> {
    fn build(&self, app: &mut App) {
        #[cfg(feature = "steam")]
        match crate::steam::SteamResource::new(self.id) {
            Ok(res) => {
                app.insert_resource(res);
            }
            Err(err) => bevy_log::warn!("{err}"),
        }
        app.init_resource::<Messages<T>>();
        app.init_resource::<Runtime>();
        app.add_systems(FixedFirst, run_tasks);
        app.add_systems(FixedPreUpdate, receive_messages::<T>);
        app.add_systems(Update, on_exit::<T>);
        app.add_observer(on_bind::<T>);
        app.add_observer(on_unbind::<T>);
        app.add_observer(on_connect::<T>);
    }
}
fn on_exit<T: P2PMessage>(
    mut exit: PopulatedMessageReader<AppExit>,
    runtime: Res<Runtime>,
    iroh: Res<IrohResource<T>>,
) {
    exit.read();
    runtime.runtime.block_on(async { iroh.close().await });
}
