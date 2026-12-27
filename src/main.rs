use jarvis_plugin_sdk::{Map, Plugin, Response, Value, process};
use std::sync::{Arc, RwLock};
use yajarvis_spruthub::client::{ClientOptions, SprutClient};
use yajarvis_spruthub::config::PluginConfig;

struct SprutHubPlugin {
    config: Arc<RwLock<PluginConfig>>,
    client: SprutClient,
}

impl SprutHubPlugin {
    fn new(settings: &Map<String, Value>) -> Self {
        let cfg = PluginConfig::from_settings(settings);
        eprintln!("spruthub: initialized ({})", cfg.summary());
        let client = SprutClient::new(ClientOptions::default());
        client.configure(cfg.clone());
        Self {
            config: Arc::new(RwLock::new(cfg)),
            client,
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
                let changed = cfg.apply_snapshot(&settings);
                eprintln!(
                    "spruthub: configured (changed={changed}, {})",
                    cfg.summary()
                );
                if changed {
                    self.client.configure(cfg.clone());
                }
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
        let client = self.client.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                client.shutdown().await;
            });
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    process::serve(|init| Ok(Box::new(SprutHubPlugin::new(&init.settings)))).await
}
