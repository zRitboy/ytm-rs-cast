use super::{PAIR, Status, set_status};
use anyhow::{Result, ensure};
use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
};
const SERVICE: &str = "urn:dial-multiscreen-org:service:dial:1";

pub async fn serve(client: &reqwest::Client, id: &str, screen: &str, name: &str, status: &tokio::sync::watch::Sender<Status>, wake: &dyn Fn()) -> Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
    let port = listener.local_addr()?.port();
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None)?;
    socket.set_reuse_address(true)?;
    socket.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 1900).into())?;
    let interfaces = if_addrs::get_if_addrs()?;
    let mut joined = false;
    for iface in &interfaces {
        if let if_addrs::IfAddr::V4(addr) = &iface.addr
            && !addr.ip.is_loopback()
            && socket
                .join_multicast_v4(&Ipv4Addr::new(239, 255, 255, 250), &addr.ip)
                .is_ok()
        {
            joined = true;
        }
    }
    ensure!(joined, "no multicast interface");
    socket.set_nonblocking(true)?;
    let udp = UdpSocket::from_std(socket.into())?;
    set_status(status, Status::Ready, wake);
    let mut buf = [0; 4096];
    let mut requests = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            result = udp.recv_from(&mut buf) => {
                let (n, peer) = result?;
                let Some(ip) = interface(peer, &interfaces) else { continue };
                let query = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                if query.lines().next().is_some_and(|line| line.split_whitespace().take(2).eq(["m-search", "*"])) && query.lines().any(|line| line.trim() == format!("st: {SERVICE}")) {
                    log::debug!("Responding to DIAL discovery from {peer}");
                    let date = httpdate::fmt_http_date(std::time::SystemTime::now());
                    let reply = format!("HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age=1800\r\nDATE: {date}\r\nEXT: \r\nLOCATION: http://{ip}:{port}/\r\nSERVER: Windows UPnP/1.0 ytm-rs/1.0\r\nST: {SERVICE}\r\nUSN: uuid:{id}::{SERVICE}\r\n\r\n");
                    let reply_socket = UdpSocket::bind((ip, 0)).await?;
                    if let Err(error) = reply_socket.send_to(reply.as_bytes(), peer).await {
                        log::warn!("DIAL response to {peer} failed: {error}");
                    }
                }
            }
            result = listener.accept() => {
                let (stream, peer) = result?;
                if requests.len() < 16 && interface(peer, &interfaces).is_some() {
                    let (client, id, screen, name) = (client.clone(), id.to_owned(), screen.to_owned(), name.to_owned());
                    requests.spawn(async move {
                        match tokio::time::timeout(Duration::from_secs(12), handle(stream,&client,&id,&screen,&name)).await {
                            Ok(Err(error)) => log::warn!("DIAL request from {peer} failed: {error}"),
                            Err(_) => log::warn!("DIAL request from {peer} timed out"),
                            _ => (),
                        }
                    });
                }
            }
            _ = requests.join_next(), if !requests.is_empty() => {}
        }
    }
}

fn interface(peer: SocketAddr, interfaces: &[if_addrs::Interface]) -> Option<Ipv4Addr> {
    let SocketAddr::V4(peer) = peer else {
        return None;
    };
    let ip = peer.ip();
    if !(ip.is_private() || ip.is_loopback() || ip.is_link_local()) {
        return None;
    }
    interfaces.iter().find_map(|i| match &i.addr {
        if_addrs::IfAddr::V4(a)
            if (u32::from(*ip) ^ u32::from(a.ip)) & u32::from(a.netmask) == 0 =>
        {
            Some(a.ip)
        }
        _ => None,
    })
}

async fn handle(
    mut stream: TcpStream,
    client: &reqwest::Client,
    id: &str,
    screen: &str,
    name: &str,
) -> Result<()> {
    let host = stream.local_addr()?.to_string();
    let mut data = Vec::new();
    let mut buf = [0; 2048];
    let (start, size, method, path) = loop {
        ensure!(data.len() < 16384);
        let n = stream.read(&mut buf).await?;
        ensure!(n > 0);
        data.extend_from_slice(&buf[..n]);
        let mut headers = [httparse::EMPTY_HEADER; 32];
        let mut req = httparse::Request::new(&mut headers);
        if let httparse::Status::Complete(start) = req.parse(&data)? {
            let header = |key: &str| {
                req.headers
                    .iter()
                    .find(|h| h.name.eq_ignore_ascii_case(key))
                    .and_then(|h| std::str::from_utf8(h.value).ok())
            };
            ensure!(header("host") == Some(&host) && header("transfer-encoding").is_none());
            let size: usize = header("content-length").unwrap_or("0").parse()?;
            ensure!(size <= 8192);
            break (
                start,
                size,
                req.method.unwrap_or("").to_owned(),
                req.path.unwrap_or("").to_owned(),
            );
        }
    };
    let have = data.len().min(start + size);
    data.resize(start + size, 0);
    stream.read_exact(&mut data[have..]).await?;
    let mut extra = String::new();
    log::debug!("DIAL {} {} from {}", method, path.split('?').next().unwrap_or(""), stream.peer_addr()?);
    let (status, xml) = match (method.as_str(), path.split('?').next().unwrap_or("").trim_end_matches('/')) {
        ("GET", "") => {
            extra = format!("Application-URL: http://{host}/apps\r\n");
            (
                "200 OK",
                format!(
                    r#"<?xml version="1.0"?><root xmlns="urn:schemas-upnp-org:device-1-0"><specVersion><major>1</major><minor>0</minor></specVersion><URLBase>http://{host}/</URLBase><device><deviceType>urn:dial-multiscreen-org:device:dial:1</deviceType><friendlyName>{}</friendlyName><manufacturer>ytm-rs</manufacturer><modelName>ytm-rs</modelName><UDN>uuid:{id}</UDN></device></root>"#,
                    xml_escape(name)
                ),
            )
        }
        ("GET", "/apps/YouTube") => (
            "200 OK",
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><service xmlns="urn:dial-multiscreen-org:schemas:dial" dialVer="1.7"><name>YouTube</name><options allowStop="false"/><state>running</state><link rel="run" href="http://{host}/apps/YouTube/run"/><additionalData xmlns="http://www.youtube.com/dial"><brand xmlns="">ytm-rs</brand><model xmlns="">Windows</model><screenId xmlns="">{screen}</screenId><theme xmlns="">m</theme><deviceId xmlns="">{id}</deviceId></additionalData></service>"#
            ),
        ),
        ("POST", "/apps/YouTube") => {
            if let Some((_, code)) =
                url::form_urlencoded::parse(&data[start..]).find(|(k, _)| k == "pairingCode")
            {
                client
                    .post(format!("{PAIR}/register_pairing_code"))
                    .form(&[
                        ("access_type", "permanent"),
                        ("app", "ytcr"),
                        ("pairing_code", &*code),
                        ("screen_id", screen),
                        ("screen_name", name),
                        ("device_id", id),
                    ])
                    .send()
                    .await?
                    .error_for_status()?;
            }
            extra = format!("Location: http://{host}/apps/YouTube/run\r\n");
            ("201 Created", String::new())
        }
        _ => ("404 Not Found", String::new()),
    };
    let reply = format!(
        "HTTP/1.1 {status}\r\n{extra}Content-Type: text/xml; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    );
    stream.write_all(reply.as_bytes()).await?;
    Ok(())
}

fn xml_escape(name: &str) -> String {
    name.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}
