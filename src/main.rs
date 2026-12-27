mod config;

use config::PluginConfig;
use jarvis_plugin_sdk::{Map, Plugin, Response, Value, process};
use std::sync::{Arc, RwLock};

struct SprutHubPlugin {
    config: Arc<RwLock<PluginConfig>>,
}

impl SprutHubPlugin {
    fn new(settings: &Map<String, Value>) -> Self {
        let cfg = PluginConfig::from_settings(settings);
        eprintln!("spruthub: initialized ({})", cfg.summary());
        Self {
            config: Arc::new(RwLock::new(cfg)),
        }
    }
}

impl Plugin for SprutHubPlugin {
    fn tools(&self) -> Vec<Value> {
        Vec::new()
    }

    fn configure(&self, settings: Map<String, Value>) {
        match self.config.write() {
            Ok(mut cfg) => {
                let changed = cfg.apply_settings(&settings);
                eprintln!(
                    "spruthub: configured (changed={changed}, {})",
                    cfg.summary()
                );
            }
            Err(_) => {
                eprintln!("spruthub: failed to acquire config write lock");
            }
        }
    }

    fn request(&self, _method: &str, _params: Value) -> Response<'_> {
        Box::pin(async { Ok(Value::Null) })
    }

    fn stop(&self) {
        eprintln!("spruthub: shutting down");
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    process::serve(|init| Ok(Box::new(SprutHubPlugin::new(&init.settings)))).await
}
