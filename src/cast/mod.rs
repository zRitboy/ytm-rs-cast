//! Native YouTube Music receiver. DIAL advertises this process; Lounge carries
//! controller commands. The UI thread owns the audio player and its queue.
mod dial;
mod lounge;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

pub const DEFAULT_NAME: &str = "zRitboy - Youtube Music";
pub const LOADING_TITLE: &str = "Carregando música…";
const PAIR: &str = "https://www.youtube.com/api/lounge/pairing";

#[derive(Clone, Default, PartialEq)]
pub struct Playback {
    pub id: String,
    pub needs_metadata: bool,
    pub state: i32,
    pub position: u64,
    pub duration: u64,
    pub volume: u32,
}

pub enum Command {
    Queue(Vec<String>, usize, Duration),
    Metadata { id: String, title: String, artist: String, art: Option<String> },
    Playing(bool),
    Seek(Duration),
    Volume(f32),
    Next,
    Previous,
}

pub struct Receiver {
    pub commands: crossbeam_channel::Receiver<Command>,
    state: watch::Sender<Playback>,
    config: watch::Sender<Config>,
    status: watch::Receiver<Status>,
    _stop: watch::Sender<()>,
}

#[derive(Clone, PartialEq)]
struct Config {
    enabled: bool,
    name: String,
}

#[derive(Clone, PartialEq)]
pub enum Status {
    Disabled,
    Starting,
    Ready,
    Connected(Option<String>),
    Error(String),
}

impl Receiver {
    pub fn start(dir: &Path, enabled: bool, name: String, wake: impl Fn() + Send + Sync + 'static) -> Self {
        let (commands_tx, commands) = crossbeam_channel::bounded(128);
        let (state, snapshot) = watch::channel(Playback::default());
        let (config, mut settings) = watch::channel(Config { enabled, name });
        let (status_tx, status) = watch::channel(Status::Disabled);
        let (stop, mut stopped) = watch::channel(());
        let dir = dir.to_owned();
        std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async move {
                let wake = Arc::new(wake);
                tokio::select! {
                    _ = stopped.changed() => (),
                    _ = async {
                        loop {
                            let current = settings.borrow().clone();
                            if !current.enabled {
                                set_status(&status_tx, Status::Disabled, &*wake);
                                if settings.changed().await.is_err() { break; }
                                continue;
                            }
                            set_status(&status_tx, Status::Starting, &*wake);
                            tokio::select! {
                                result = run(&dir, &commands_tx, &snapshot, &current.name, &status_tx, wake.clone()) => {
                                    if let Err(e) = result {
                                        log::warn!("Cast receiver retry: {e}");
                                        set_status(&status_tx, Status::Error(e.to_string()), &*wake);
                                    }
                                    tokio::select! {
                                        _ = tokio::time::sleep(Duration::from_secs(5)) => (),
                                        _ = settings.changed() => (),
                                    }
                                }
                                _ = settings.changed() => (),
                            }
                        }
                    } => ()
                }
            });
        });
        Self {
            commands,
            state,
            config,
            status,
            _stop: stop,
        }
    }

    pub fn publish(&self, value: Playback) {
        self.state.send_if_modified(|old| {
            if *old == value {
                return false;
            }
            *old = value;
            true
        });
    }

    pub fn configure(&self, enabled: bool, name: &str) {
        let name = clean_name(name);
        self.config.send_if_modified(|old| {
            let next = Config { enabled, name };
            if *old == next { return false; }
            *old = next;
            true
        });
    }

    pub fn status(&self) -> Status {
        self.status.borrow().clone()
    }
}

pub fn clean_name(name: &str) -> String {
    let name: String = name.trim().chars().filter(|c| !c.is_control()).take(60).collect();
    if name.trim().is_empty() { DEFAULT_NAME.to_owned() } else { name }
}

fn set_status(status: &watch::Sender<Status>, next: Status, wake: &dyn Fn()) {
    if status.send_if_modified(|old| {
        if *old == next { return false; }
        *old = next;
        true
    }) { wake(); }
}

async fn run(
    dir: &Path,
    tx: &crossbeam_channel::Sender<Command>,
    state: &watch::Receiver<Playback>,
    name: &str,
    status: &watch::Sender<Status>,
    wake: Arc<dyn Fn() + Send + Sync>,
) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(8))
        .build()?;
    let file: PathBuf = dir.join("cast-receiver.json");
    let (device, screen): (uuid::Uuid, String) = match std::fs::read(&file) {
        Ok(bytes) => {
            let (id, s): (String, String) = serde_json::from_slice(&bytes)?;
            (id.parse()?, s)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let s = client
                .get(format!("{PAIR}/generate_screen_id"))
                .timeout(Duration::from_secs(12))
                .send()
                .await?
                .error_for_status()?
                .text()
                .await?;
            let s = s.trim().to_owned();
            anyhow::ensure!(valid_screen(&s), "invalid screen identity");
            let id = uuid::Uuid::new_v4();
            std::fs::create_dir_all(dir)?;
            let tmp = file.with_extension("tmp");
            std::fs::write(&tmp, serde_json::to_vec(&(id.to_string(), &s))?)?;
            std::fs::rename(tmp, &file)?;
            (id, s)
        }
        Err(e) => return Err(e.into()),
    };
    anyhow::ensure!(valid_screen(&screen), "invalid stored screen identity");
    let device = device.to_string();
    tokio::select! {
        result = dial::serve(&client, &device, &screen, name, status, &*wake) => result,
        _ = async {
            loop {
                if let Err(error) = lounge::session(&client, &device, &screen, name, tx, state.clone(), status, wake.clone()).await {
                    if let Some(http) = error.downcast_ref::<reqwest::Error>() {
                        log::debug!("Renewing Cast session (HTTP {:?})", http.status());
                    } else {
                        log::warn!("Renewing Cast session: {error}");
                    }
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        } => Ok(()),
    }
}

fn valid_screen(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}
