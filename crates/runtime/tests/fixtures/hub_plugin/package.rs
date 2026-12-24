// The teaching plugin of this directory, as an application hands it to the hub.
#![allow(dead_code)]

use runtime::embed::PluginPackage;

pub const MANIFEST: &str = include_str!("manifest.toml");
pub const MODULE: &str = include_str!("hub.lua");
pub const WIDGETS: &str = include_str!("widgets.md");

pub fn package() -> PluginPackage {
    PluginPackage {
        manifest: MANIFEST.into(),
        module: MODULE.into(),
        vocab: WIDGETS.into(),
    }
}
