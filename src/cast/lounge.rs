use super::{Command, PAIR, Playback, Status, set_status};
use anyhow::{Context, Result, ensure};
use reqwest::{Client, Response};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

const BIND: &str = "https://www.youtube.com/api/lounge/bc/bind";
const LIMIT: usize = 1 << 20;

fn frames(buffer: &mut Vec<u8>) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < buffer.len() {
        if buffer[pos].is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        let Some(nl) = buffer[pos..].iter().position(|&v| v == b'\n') else {
            break;
        };
        ensure!(nl <= 10, "invalid receiver frame");
        let len: usize = std::str::from_utf8(&buffer[pos..pos + nl])?
            .trim()
            .parse()?;
        ensure!(len <= LIMIT);
        let start = pos + nl + 1;
        if buffer.len() < start + len {
            break;
        }
        out.extend(serde_json::from_slice::<Vec<Value>>(
            &buffer[start..start + len],
        )?);
        pos = start + len;
    }
    buffer.drain(..pos);
    ensure!(buffer.len() <= LIMIT + 16);
    Ok(out)
}

fn command(name: &str, args: &Value) -> Option<Command> {
    let number = |key: &str| {
        args[key]
            .as_f64()
            .or_else(|| args[key].as_str()?.parse::<f64>().ok())
            .filter(|n| n.is_finite())
    };
    let offset = Duration::from_secs_f64(number("currentTime").unwrap_or(0.).clamp(0., 604800.));
    Some(match name {
        "setPlaylist" | "setVideo" => {
            let video = args["videoId"].as_str().unwrap_or("");
            let valid = |s: &str| {
                s.len() == 11
                    && s.bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
            };
            let mut ids: Vec<String> = args["videoIds"]
                .as_str()
                .unwrap_or(video)
                .split(',')
                .filter(|s| valid(s))
                .take(2000)
                .map(String::from)
                .collect();
            if valid(video) && !ids.iter().any(|s| s == video) {
                ids.insert(0, video.to_owned());
            }
            if ids.is_empty() {
                return None;
            }
            let index = ids.iter().position(|s| s == video).unwrap_or_else(|| {
                (number("currentIndex").unwrap_or(0.) as usize).min(ids.len() - 1)
            });
            Command::Queue(ids, index, offset)
        }
        "play" => Command::Playing(true),
        "pause" | "stopVideo" => Command::Playing(false),
        "seekTo" => Command::Seek(Duration::from_secs_f64(
            number("newTime")
                .unwrap_or(offset.as_secs_f64())
                .clamp(0., 604800.),
        )),
        "setVolume" => Command::Volume((number("volume")?.clamp(0., 100.) / 100.) as f32),
        "next" => Command::Next,
        "previous" => Command::Previous,
        _ => return None,
    })
}

struct Channel<'a> {
    client: &'a Client,
    base: Vec<(&'a str, String)>,
    sid: String,
    gsession: String,
    aid: i64,
    rid: u64,
    ofs: usize,
    cpn: String,
}

impl Channel<'_> {
    fn url(&self) -> url::Url {
        let mut url = url::Url::parse(BIND).unwrap();
        let mut q = url.query_pairs_mut();
        for (key, value) in &self.base {
            q.append_pair(key, value);
        }
        if !self.sid.is_empty() {
            q.append_pair("SID", &self.sid)
                .append_pair("gsessionid", &self.gsession)
                .append_pair("AID", &self.aid.to_string());
        }
        drop(q);
        url
    }

    async fn poll(&self) -> Result<Response> {
        Ok(self
            .client
            .get(self.url())
            .query(&[("RID", "rpc"), ("CI", "0"), ("TYPE", "xmlhttp")])
            .timeout(Duration::from_secs(85))
            .send()
            .await?
            .error_for_status()?)
    }

    async fn report(&mut self, s: &Playback) -> Result<()> {
        let mut form = vec![
            ("count".to_owned(), "3".to_owned()),
            ("ofs".into(), self.ofs.to_string()),
        ];
        for (i, name) in ["nowPlaying", "onStateChange", "onVolumeChanged"]
            .iter()
            .enumerate()
        {
            let mut field = |k: &str, v: String| form.push((format!("req{i}_{k}"), v));
            field("_sc", name.to_string());
            if i == 2 {
                field("volume", s.volume.to_string());
                field("muted", (s.volume == 0).to_string());
            } else {
                field("videoId", s.id.clone());
                field("state", s.state.to_string());
                field("currentTime", s.position.to_string());
                field("duration", s.duration.to_string());
                field("cpn", self.cpn.clone());
            }
        }
        self.rid += 1;
        self.client
            .post(self.url())
            .query(&[("RID", self.rid)])
            .form(&form)
            .timeout(Duration::from_secs(10))
            .send()
            .await?
            .error_for_status()?;
        self.ofs += 3;
        Ok(())
    }
}

pub async fn session(
    client: &Client,
    id: &str,
    screen: &str,
    receiver_name: &str,
    tx: &crossbeam_channel::Sender<Command>,
    mut state: watch::Receiver<Playback>,
    status: &watch::Sender<Status>,
    wake: Arc<dyn Fn() + Send + Sync>,
) -> Result<()> {
    let token: Value = client
        .post(format!("{PAIR}/get_lounge_token_batch"))
        .form(&[("screen_ids", screen)])
        .timeout(Duration::from_secs(12))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let token = token["screens"][0]["loungeToken"]
        .as_str()
        .context("missing screen token")?;
    let mut ch = Channel {
        client,
        base: [
            ("device", "LOUNGE_SCREEN"),
            ("id", id),
            ("name", receiver_name),
            ("app", "ytcr"),
            ("theme", "m"),
            ("mdxVersion", "2"),
            ("cst", "m"),
            ("capabilities", "dsp"),
            ("VER", "8"),
            ("v", "2"),
            ("loungeIdToken", token),
        ]
        .into_iter()
        .map(|(k, v)| (k, v.to_owned()))
        .collect(),
        sid: String::new(),
        gsession: String::new(),
        aid: -1,
        rid: 1,
        ofs: 0,
        cpn: uuid::Uuid::new_v4().simple().to_string()[..16].into(),
    };
    let response = client
        .post(ch.url())
        .query(&[("RID", "1"), ("CVER", "1")])
        .form(&[("count", "0")])
        .timeout(Duration::from_secs(12))
        .send()
        .await?
        .error_for_status()?;
    let mut buffer = response.bytes().await?.to_vec();
    let mut initial = frames(&mut buffer)?;
    for event in &initial {
        match event[1][0].as_str() {
            Some("c") => ch.sid = event[1][1].as_str().unwrap_or("").into(),
            Some("S") => ch.gsession = event[1][1].as_str().unwrap_or("").into(),
            _ => (),
        }
    }
    ensure!(!ch.sid.is_empty(), "receiver session unavailable");
    log::info!("Cast session ready ({receiver_name})");
    let mut connected = false;
    // A controller joining from YouTube Music owns the first queue. Do not send
    // the receiver's old, paused queue back during the handshake: the mobile app
    // would otherwise replace its selected song before it can send `setPlaylist`.
    let mut awaiting_controller_queue = false;
    let mut keep_pc_until: Option<tokio::time::Instant> = None;
    let mut last: Option<Playback> = None;
    let mut metadata_requested = String::new();
    loop {
        let mut response = ch.poll().await?;
        loop {
            let mut report = false;
            for event in initial.drain(..) {
                let Some(seq) = event[0].as_i64() else {
                    continue;
                };
                if seq <= ch.aid {
                    continue;
                }
                ch.aid = seq;
                let name = event[1][0].as_str().unwrap_or("");
                match name {
                    "remoteConnected" => {
                        connected = true;
                        let pc_playing = state.borrow().state == 1;
                        awaiting_controller_queue = !pc_playing;
                        keep_pc_until = pc_playing.then(|| tokio::time::Instant::now() + Duration::from_secs(3));
                        report = pc_playing;
                        set_status(status, Status::Connected(remote_name(&event[1][1])), &*wake);
                    }
                    "remoteDisconnected" => {
                        connected = false;
                        awaiting_controller_queue = false;
                        keep_pc_until = None;
                        set_status(status, Status::Ready, &*wake);
                    }
                    "getNowPlaying" | "getVolume" | "getPlaylist" if !awaiting_controller_queue => report = true,
                    "stop" => anyhow::bail!("session ended"),
                    _ => {
                        if let Some(cmd) = command(name, &event[1][1]) {
                            if keep_pc_until.is_some_and(|until| tokio::time::Instant::now() < until) {
                                // Mobile YouTube Music may emit Play for its paused
                                // selection while joining. Ignore the initial handoff
                                // commands and publish the PC's current playback.
                                continue;
                            }
                            keep_pc_until = None;
                            if let Command::Queue(ids, index, _) = &cmd {
                                // This is the phone's authoritative selection for
                                // the newly connected Cast session.
                                awaiting_controller_queue = false;
                                if let Some(id) = ids.get(*index).cloned() {
                                    let client = client.clone();
                                    let tx = tx.clone();
                                    let wake = wake.clone();
                                    tokio::spawn(async move {
                                        if let Ok(response) = client.get("https://www.youtube.com/oembed")
                                            .query(&[("url", format!("https://www.youtube.com/watch?v={id}")), ("format", "json".to_owned())])
                                            .timeout(Duration::from_secs(8)).send().await
                                            && let Ok(response) = response.error_for_status()
                                            && let Ok(value) = response.json::<Value>().await
                                        {
                                            let title = value["title"].as_str().unwrap_or("").to_owned();
                                            let artist = value["author_name"].as_str().unwrap_or("").to_owned();
                                            let art = value["thumbnail_url"].as_str().map(str::to_owned);
                                            if !title.is_empty() && tx.try_send(Command::Metadata { id, title, artist, art }).is_ok() { wake(); }
                                        }
                                    });
                                }
                            }
                            connected = true;
                            if !matches!(&*status.borrow(), Status::Connected(_)) {
                                set_status(status, Status::Connected(None), &*wake);
                            }
                            tx.try_send(cmd)
                                .map_err(|_| anyhow::anyhow!("receiver queue unavailable"))?;
                            wake();
                        }
                    }
                }
            }
            let snap = state.borrow_and_update().clone();
            if snap.needs_metadata && !snap.id.is_empty() && metadata_requested != snap.id {
                metadata_requested = snap.id.clone();
                let client = client.clone();
                let tx = tx.clone();
                let wake = wake.clone();
                let id = snap.id.clone();
                tokio::spawn(async move {
                    if let Ok(response) = client.get("https://www.youtube.com/oembed")
                        .query(&[("url", format!("https://www.youtube.com/watch?v={id}")), ("format", "json".to_owned())])
                        .timeout(Duration::from_secs(8)).send().await
                        && let Ok(response) = response.error_for_status()
                        && let Ok(value) = response.json::<Value>().await
                    {
                        let title = value["title"].as_str().unwrap_or("").to_owned();
                        let artist = value["author_name"].as_str().unwrap_or("").to_owned();
                        let art = value["thumbnail_url"].as_str().map(str::to_owned);
                        if !title.is_empty() && tx.try_send(Command::Metadata { id, title, artist, art }).is_ok() { wake(); }
                    }
                });
            }
            if !awaiting_controller_queue && (report
                || connected
                    && last.as_ref().is_none_or(|v| {
                        v.id != snap.id
                            || v.state != snap.state
                            || v.volume != snap.volume
                            || v.position.abs_diff(snap.position) >= 5
                            || v.duration != snap.duration
                    }))
            {
                ch.report(&snap).await?;
                last = Some(snap);
            }
            tokio::select! {
                chunk = response.chunk() => {
                    let Some(chunk) = chunk? else { ensure!(buffer.is_empty()); break };
                    buffer.extend_from_slice(&chunk);
                    initial = frames(&mut buffer)?;
                }
                changed = state.changed() => { changed?; }
            }
        }
    }
}

fn remote_name(data: &Value) -> Option<String> {
    ["name", "deviceName", "clientName"]
        .into_iter()
        .filter_map(|key| data.get(key).and_then(Value::as_str))
        .map(str::trim)
        .find(|name| !name.is_empty() && name.len() <= 80)
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fragmented_command_dispatches_selected_track() {
        let payload = r#"[[3,["setPlaylist",{"videoIds":"abcdefghijk,01234567890","videoId":"01234567890","currentTime":"5"}]]]"#;
        let mut buffer = format!("{}\n{}", payload.len(), &payload[..12]).into_bytes();
        assert!(frames(&mut buffer).unwrap().is_empty());
        buffer.extend_from_slice(&payload.as_bytes()[12..]);
        let event = frames(&mut buffer).unwrap().remove(0);
        assert!(
            matches!(command(event[1][0].as_str().unwrap(), &event[1][1]), Some(Command::Queue(ids,1,offset)) if ids.len()==2 && offset.as_secs()==5)
        );
        assert!(buffer.is_empty());
    }
}
