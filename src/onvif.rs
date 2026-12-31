use base64::{engine::general_purpose::STANDARD as B64, Engine};
use rand::Rng;
use regex::Regex;
use sha1::{Digest, Sha1};
use std::collections::HashSet;
use std::time::{Duration, Instant};

const ENV: &str = r#"<?xml version="1.0" encoding="UTF-8"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:tt="http://www.onvif.org/ver10/schema">"#;

pub struct Ptz {
    host: String,
    port: u16,
    user: String,
    pass: String,
    skew_s: i64,
    ptz_port: u16,
    ptz_path: String,
    profile: String,
    pub has_zoom: bool,
}

impl Ptz {
    pub fn new(host: &str, user: &str, pass: &str) -> Self {
        Self::new_with_port(host, 80, user, pass)
    }

    pub(crate) fn new_with_port(host: &str, port: u16, user: &str, pass: &str) -> Self {
        Ptz {
            host: host.into(),
            port,
            user: user.into(),
            pass: pass.into(),
            skew_s: 0,
            ptz_port: port,
            ptz_path: String::new(),
            profile: String::new(),
            has_zoom: false,
        }
    }

    #[cfg(test)]
    pub fn host(&self) -> &str {
        &self.host
    }

    #[cfg(test)]
    pub fn profile(&self) -> &str {
        &self.profile
    }

    pub fn connect(&mut self, ch: u32, single: bool, cancelled: &dyn Fn() -> bool) -> Result<(), String> {
        let started = Instant::now();
        let check = || -> Result<(), String> {
            if cancelled() {
                return Err("Operação cancelada.".into());
            }
            if started.elapsed() >= Duration::from_secs(30) {
                return Err("Tempo esgotado na conexão ONVIF.".into());
            }
            Ok(())
        };
        let dev = "/onvif/device_service";
        check()?;
        let time = self.post(self.port, dev, r#"<GetSystemDateAndTime xmlns="http://www.onvif.org/ver10/device/wsdl"/>"#, false)?;
        let re = Regex::new(r"(?s)UTCDateTime>.*?Hour>(\d+)<.*?Minute>(\d+)<.*?Second>(\d+)<.*?Year>(\d+)<.*?Month>(\d+)<.*?Day>(\d+)<").unwrap();
        if let Some(m) = re.captures(&time) {
            let n = |i: usize| m[i].parse::<u32>().unwrap_or(0);
            if let Some(cam) = chrono::NaiveDate::from_ymd_opt(n(4) as i32, n(5), n(6)).and_then(|d| d.and_hms_opt(n(1), n(2), n(3))) {
                self.skew_s = cam.and_utc().timestamp() - chrono::Utc::now().timestamp();
            }
        }
        check()?;
        let caps = self.post(self.port, dev, r#"<GetCapabilities xmlns="http://www.onvif.org/ver10/device/wsdl"><Category>All</Category></GetCapabilities>"#, true)?;
        let media = xaddr(&caps, "Media", &self.host, self.port);
        let ptz = xaddr(&caps, "PTZ", &self.host, self.port);
        let (Some((media_port, media_path)), Some((ptz_port, ptz_path))) = (media, ptz) else {
            return Err("A câmera não informa serviço PTZ por ONVIF.".into());
        };
        self.ptz_port = ptz_port;
        self.ptz_path = ptz_path;
        check()?;
        let profs = self.post(media_port, &media_path, r#"<GetProfiles xmlns="http://www.onvif.org/ver10/media/wsdl"/>"#, true)?;
        let all = parse_profiles(&profs);
        let mut distinct_sources = HashSet::new();
        let mut anon_sources = 0usize;
        let mut seen_ptz_sources = HashSet::new();
        let mut candidates = Vec::new();
        for p in &all {
            match &p.source {
                Some(src) => { distinct_sources.insert(src.as_str()); }
                None => anon_sources += 1,
            }
            if p.has_ptz && let Some(tok) = &p.token {
                let keep = match &p.source {
                    Some(src) => seen_ptz_sources.insert(src.as_str()),
                    None => true,
                };
                if keep {
                    candidates.push(tok.clone());
                }
            }
        }
        if candidates.is_empty() {
            return Err("Nenhuma câmera com PTZ foi informada por este aparelho.".into());
        }
        let total_sources = distinct_sources.len() + anon_sources;
        let chosen = if single && total_sources == 1 {
            Some(candidates[0].clone())
        } else {
            // Percorre todos: aparelho que ignora o perfil repete o mesmo canal, e aí não dá para saber qual é.
            let mut matches = Vec::new();
            for tok in &candidates {
                check()?;
                let body = format!(
                    r#"<GetStreamUri xmlns="http://www.onvif.org/ver10/media/wsdl"><StreamSetup><tt:Stream>RTP-Unicast</tt:Stream><tt:Transport><tt:Protocol>RTSP</tt:Protocol></tt:Transport></StreamSetup><ProfileToken>{}</ProfileToken></GetStreamUri>"#,
                    esc(tok)
                );
                match self.post(media_port, &media_path, &body, true) {
                    Ok(resp) => {
                        if let Some(uri) = extract_uri(&resp)
                            && uri_channel(&uri) == Some(ch)
                        {
                            matches.push(tok.clone());
                        }
                    }
                    Err(e) if e.contains("Usuário ou senha recusados") => return Err(e),
                    Err(_) => continue,
                }
            }
            if matches.len() == 1 { matches.pop() } else { None }
        };
        let Some(profile) = chosen else {
            return Err(format!("Não deu para confirmar qual câmera é a do canal {ch}; PTZ não liberado."));
        };
        check()?;
        let path = self.ptz_path.clone();
        self.has_zoom = self.post(self.ptz_port, &path, r#"<GetNodes xmlns="http://www.onvif.org/ver20/ptz/wsdl"/>"#, true)?.contains("ZoomVelocitySpace");
        self.profile = profile;
        Ok(())
    }

    pub fn mv(&self, pan: f64, tilt: f64, zoom: f64) -> Result<(), String> {
        let z = if self.has_zoom { format!(r#"<tt:Zoom x="{zoom}"/>"#) } else { String::new() };
        self.post(
            self.ptz_port,
            &self.ptz_path,
            &format!(
                r#"<ContinuousMove xmlns="http://www.onvif.org/ver20/ptz/wsdl"><ProfileToken>{}</ProfileToken><Velocity><tt:PanTilt x="{pan}" y="{tilt}"/>{z}</Velocity><Timeout>PT1S</Timeout></ContinuousMove>"#,
                esc(&self.profile)
            ),
            true,
        )
        .map(|_| ())
    }

    pub fn stop(&self) -> Result<(), String> {
        let z = if self.has_zoom { "<Zoom>true</Zoom>" } else { "" };
        self.post(
            self.ptz_port,
            &self.ptz_path,
            &format!(
                r#"<Stop xmlns="http://www.onvif.org/ver20/ptz/wsdl"><ProfileToken>{}</ProfileToken><PanTilt>true</PanTilt>{z}</Stop>"#,
                esc(&self.profile)
            ),
            true,
        )
        .map(|_| ())
    }

    fn post(&self, port: u16, path: &str, body: &str, auth: bool) -> Result<String, String> {
        let mut header = String::new();
        if auth {
            let mut nonce = [0u8; 16];
            rand::rng().fill_bytes(&mut nonce);
            let created = (chrono::Utc::now() + chrono::Duration::seconds(self.skew_s)).format("%Y-%m-%dT%H:%M:%SZ").to_string();
            let mut h = Sha1::new();
            h.update(nonce);
            h.update(created.as_bytes());
            h.update(self.pass.as_bytes());
            header = format!(r#"<s:Header><Security xmlns="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"><UsernameToken><Username>{}</Username><Password Type="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest">{}</Password><Nonce EncodingType="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary">{}</Nonce><Created xmlns="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd">{}</Created></UsernameToken></Security></s:Header>"#,
                esc(&self.user), B64.encode(h.finalize()), B64.encode(nonce), created);
        }
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(5)))
            .http_status_as_error(false)
            .proxy(None) // aparelho é da rede local: credencial não passa por proxy do sistema
            .build().into();
        let mut r = agent.post(&format!("http://{}:{}{}", self.host, port, path))
            .header("Content-Type", "application/soap+xml; charset=utf-8")
            .send(format!("{ENV}{header}<s:Body>{body}</s:Body></s:Envelope>").as_bytes())
            .map_err(|e| format!("Sem resposta ONVIF em {}:{}: {e}", self.host, port))?;
        let code = r.status().as_u16();
        let text = r.body_mut().read_to_string().unwrap_or_default();
        if code != 200 {
            return Err(if text.contains("NotAuthorized") || code == 401 { "Usuário ou senha recusados pela câmera.".into() } else { format!("Erro ONVIF HTTP {code}") });
        }
        Ok(text)
    }
}

struct ProfileInfo {
    token: Option<String>,
    source: Option<String>,
    has_ptz: bool,
}

fn parse_profiles(xml: &str) -> Vec<ProfileInfo> {
    let re_prof = Regex::new(r#"(?s)<(?:[A-Za-z0-9_-]+:)?Profiles\b((?:[^/>]|/[^>])*)>(.*?)</(?:[A-Za-z0-9_-]+:)?Profiles>"#).unwrap();
    let re_tok = Regex::new(r#"\btoken=(?:"([^"]+)"|'([^']+)')"#).unwrap();
    let re_vsc = Regex::new(r#"(?s)<(?:[A-Za-z0-9_-]+:)?VideoSourceConfiguration\b(?:[^/>]|/[^>])*>(.*?)</(?:[A-Za-z0-9_-]+:)?VideoSourceConfiguration>"#).unwrap();
    let re_src = Regex::new(r#"(?s)<(?:[A-Za-z0-9_-]+:)?SourceToken\b[^>]*>([^<]+)</(?:[A-Za-z0-9_-]+:)?SourceToken>"#).unwrap();
    let re_ptz = Regex::new(r#"<(?:[A-Za-z0-9_-]+:)?PTZConfiguration\b"#).unwrap();
    let mut out = Vec::new();
    for cap in re_prof.captures_iter(xml) {
        let attrs = &cap[1];
        let body = &cap[2];
        let token = re_tok
            .captures(attrs)
            .and_then(|m| m.get(1).or_else(|| m.get(2)))
            .map(|m| unesc(m.as_str()));
        let source = re_vsc
            .captures(body)
            .and_then(|v| v.get(1))
            .and_then(|v| re_src.captures(v.as_str()))
            .map(|m| unesc(m[1].trim()))
            .filter(|s| !s.is_empty());
        let has_ptz = re_ptz.is_match(body);
        out.push(ProfileInfo { token, source, has_ptz });
    }
    out
}

fn extract_uri(xml: &str) -> Option<String> {
    let re = Regex::new(r"(?s)<(?:[A-Za-z0-9_-]+:)?Uri\b[^>]*>([^<]+)</(?:[A-Za-z0-9_-]+:)?Uri>").unwrap();
    re.captures(xml).map(|m| m[1].trim().to_string()).filter(|s| !s.is_empty())
}

pub(crate) fn uri_channel(uri: &str) -> Option<u32> {
    let uri = uri.trim().split('#').next().unwrap_or("");
    let (path, query) = match uri.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (uri, None),
    };
    if let Some(q) = query {
        let q = q.replace("&amp;", "&");
        for part in q.split('&') {
            if let Some((k, v)) = part.split_once('=')
                && k.eq_ignore_ascii_case("channel")
                && !v.is_empty()
                && v.bytes().all(|b| b.is_ascii_digit())
                && let Ok(n) = v.parse::<u32>()
                && n > 0
            {
                return Some(n);
            }
        }
    }
    let re_hik = Regex::new(r"(?i)/streaming/channels/(\d+)(?:/|$)").unwrap();
    if let Some(m) = re_hik.captures(path)
        && let Some(raw) = m.get(1)
        && raw.as_str().len() >= 3
        && let Ok(n) = raw.as_str().parse::<u32>()
        && n / 100 > 0
    {
        return Some(n / 100);
    }
    None
}

fn xaddr(caps: &str, service: &str, expected_host: &str, fallback_port: u16) -> Option<(u16, String)> {
    let re_blk = Regex::new(&format!(
        r"(?s)<(?:[A-Za-z0-9_-]+:)?{service}\b(?:[^/>]|/[^>])*>(.*?)</(?:[A-Za-z0-9_-]+:)?{service}>"
    )).unwrap();
    let re_url = Regex::new(
        r"(?s)<(?:[A-Za-z0-9_-]+:)?XAddr\b[^>]*>\s*(?i:(https?))://([^/<\s]+)(/[^<\s]*)?"
    ).unwrap();
    let blk = re_blk.captures(caps)?.get(1)?.as_str();
    let m = re_url.captures(blk)?;
    let scheme = &m[1];
    let authority = &m[2];
    let path = m.get(3).map_or("/", |p| p.as_str()).to_string();
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    let (host, port_str) = if let Some(rest) = hostport.strip_prefix('[') {
        let (h, after) = rest.split_once(']')?;
        (h, after.strip_prefix(':'))
    } else if let Some((h, p)) = hostport.rsplit_once(':')
        && !h.contains(':')
    {
        (h, Some(p))
    } else {
        (hostport, None)
    };
    let expected = expected_host.trim_matches(|c| c == '[' || c == ']');
    let port = if scheme.eq_ignore_ascii_case("http") && host.eq_ignore_ascii_case(expected) {
        match port_str {
            None => 80,
            Some(s) => s.parse::<u16>().ok().filter(|&p| p > 0).unwrap_or(fallback_port),
        }
    } else {
        fallback_port
    };
    Some((port, path))
}

fn esc(s: &str) -> String { s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;") }

pub(crate) fn unesc(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

#[cfg(test)]
mod t {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    fn read_http_request(s: &mut std::net::TcpStream) -> String {
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let mut hdr_end = None;
        let mut content_len = 0usize;
        loop {
            let n = s.read(&mut buf).unwrap_or(0);
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if hdr_end.is_none()
                && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
            {
                hdr_end = Some(pos + 4);
                let hdr = String::from_utf8_lossy(&raw[..pos + 4]);
                for line in hdr.lines() {
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
            }
            if let Some(end) = hdr_end
                && raw.len() >= end + content_len
            {
                break;
            }
        }
        String::from_utf8_lossy(&raw).into_owned()
    }

    fn serve_custom(
        handler: impl Fn(u16, &str) -> (&'static str, String) + Send + 'static,
    ) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let reqs = Arc::new(Mutex::new(Vec::new()));
        let reqs_c = reqs.clone();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut s = stream;
                let req = read_http_request(&mut s);
                if req.contains("ShutdownServer") {
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    break;
                }
                reqs_c.lock().unwrap().push(req.clone());
                let (status, body) = handler(port, &req);
                let resp = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = s.write_all(resp.as_bytes());
            }
        });
        (port, reqs, handle)
    }

    fn shutdown(port: u16, h: std::thread::JoinHandle<()>) {
        let _ = ureq::post(&format!("http://127.0.0.1:{port}/onvif/device_service")).send("ShutdownServer");
        h.join().unwrap();
    }

    const TIME_OK: &str = "<UTCDateTime><Time><Hour>12</Hour><Minute>0</Minute><Second>0</Second></Time><Date><Year>2026</Year><Month>12</Month><Day>27</Day></Date></UTCDateTime>";
    const NODES_ZOOM: &str = "<tptz:Node><tt:SupportedPTZSpaces><tt:ContinuousZoomVelocitySpace/></tt:SupportedPTZSpaces></tptz:Node>";

    fn caps_local(port: u16) -> String {
        format!("<tt:Media><tt:XAddr>http://127.0.0.1:{port}/onvif/media</tt:XAddr></tt:Media><tt:PTZ><tt:XAddr>http://127.0.0.1:{port}/onvif/ptz</tt:XAddr></tt:PTZ>")
    }

    fn serve_onvif(fail_stop: bool) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
        serve_custom(move |port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", r#"<trt:Profiles token="p1_noptz"><trt:Name>P1</trt:Name><tt:VideoSourceConfiguration token="v1"><tt:SourceToken>src1</tt:SourceToken></tt:VideoSourceConfiguration></trt:Profiles><trt:Profiles token="p2_ptz"><trt:Name>P2</trt:Name><tt:VideoSourceConfiguration token="v2"><tt:SourceToken>src2</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="cfg2"/></trt:Profiles>"#.into())
            } else if req.contains("GetStreamUri") && req.contains("<ProfileToken>p2_ptz</ProfileToken>") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://127.0.0.1:554/cam/realmonitor?channel=2&amp;subtype=0</tt:Uri></trt:MediaUri>".into())
            } else if req.contains("GetNodes") {
                ("200 OK", NODES_ZOOM.into())
            } else if req.contains("Stop") && fail_stop {
                ("500 Internal Server Error", "fail".into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        })
    }

    #[test]
    fn connect_exige_canal_confirmado_com_ptz_e_mv_envia_timeout() {
        let (port, reqs, h) = serve_onvif(false);
        // canal inexistente
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        assert!(p.connect(99, false, &|| false).is_err());
        // canal 1 sem PTZConfiguration
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        assert!(p.connect(1, false, &|| false).is_err());
        // canal 2 válido em segundo lugar
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        p.connect(2, false, &|| false).unwrap();
        assert_eq!(p.profile(), "p2_ptz");
        p.mv(0.5, 0.0, 0.0).unwrap();
        p.stop().unwrap();

        shutdown(port, h);

        let log = reqs.lock().unwrap();
        let mv_req = log.iter().find(|r| r.contains("ContinuousMove")).unwrap();
        assert!(mv_req.contains("<ProfileToken>p2_ptz</ProfileToken>"));
        assert!(mv_req.contains("<Timeout>PT1S</Timeout>"));
        let stop_req = log.iter().find(|r| r.contains("<Stop ")).unwrap();
        assert!(stop_req.contains("<ProfileToken>p2_ptz</ProfileToken>"));
    }

    #[test]
    fn uri_channel_extrai_query_e_hikvision() {
        assert_eq!(uri_channel("rtsp://10.0.0.1/cam/realmonitor?channel=1&subtype=0"), Some(1));
        assert_eq!(uri_channel("rtsp://10.0.0.1/cam/realmonitor?subtype=0&amp;channel=12&amp;unicast=true"), Some(12));
        assert_eq!(uri_channel("rtsp://10.0.0.1/cam/realmonitor?subchannel=2&amp;my_channel=3"), None);
        assert_eq!(uri_channel("rtsp://10.0.0.1/cam/realmonitor?channel=0"), None);
        assert_eq!(uri_channel("rtsp://10.0.0.1/cam/realmonitor?channel=abc"), None);
        assert_eq!(uri_channel("rtsp://10.0.0.1:554/Streaming/Channels/101"), Some(1));
        assert_eq!(uri_channel("rtsp://10.0.0.1:554/streaming/channels/1602?transportmode=unicast"), Some(16));
        assert_eq!(uri_channel("rtsp://10.0.0.1:554/ISAPI/STREAMING/CHANNELS/201/"), Some(2));
        assert_eq!(uri_channel("rtsp://10.0.0.1:554/Streaming/Channels/01"), None);
        assert_eq!(uri_channel("rtsp://10.0.0.1:554/Streaming/Channels/101x"), None);
        assert_eq!(uri_channel("rtsp://10.0.0.1:554/live/main"), None);
    }

    #[test]
    fn dvr_dahua_fora_de_ordem_deduplica_por_source_token() {
        let (port, reqs, h) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", concat!(
                    r#"<trt:Profiles token="p_ch3_main"><tt:VideoSourceConfiguration><tt:SourceToken>V3</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z3"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p_ch3_sub"><tt:VideoSourceConfiguration><tt:SourceToken>V3</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z3"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p_ch1_main"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p_ch1_sub"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p_ch2&amp;main"><tt:VideoSourceConfiguration><tt:SourceToken>V2</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z2"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p_ch2_sub"><tt:VideoSourceConfiguration><tt:SourceToken>V2</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z2"/></trt:Profiles>"#,
                ).into())
            } else if req.contains("GetStreamUri") && req.contains("<ProfileToken>p_ch3_main</ProfileToken>") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1/cam/realmonitor?channel=3&amp;subtype=0</tt:Uri></trt:MediaUri>".into())
            } else if req.contains("GetStreamUri") && req.contains("<ProfileToken>p_ch1_main</ProfileToken>") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1/cam/realmonitor?channel=1&amp;subtype=0</tt:Uri></trt:MediaUri>".into())
            } else if req.contains("GetStreamUri") && req.contains("<ProfileToken>p_ch2&amp;main</ProfileToken>") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1/cam/realmonitor?channel=2&amp;subtype=0</tt:Uri></trt:MediaUri>".into())
            } else if req.contains("GetNodes") {
                ("200 OK", NODES_ZOOM.into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });

        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        p.connect(2, false, &|| false).unwrap();
        assert_eq!(p.profile(), "p_ch2&main");
        p.mv(0.2, 0.0, 0.0).unwrap();

        shutdown(port, h);

        let log = reqs.lock().unwrap();
        let uri_reqs: Vec<_> = log.iter().filter(|r| r.contains("GetStreamUri")).collect();
        assert_eq!(uri_reqs.len(), 3);
        assert!(!uri_reqs.iter().any(|r| r.contains("_sub")));
        let mv_req = log.iter().find(|r| r.contains("ContinuousMove")).unwrap();
        assert!(mv_req.contains("<ProfileToken>p_ch2&amp;main</ProfileToken>"));
    }

    #[test]
    fn hikvision_escolhe_canal_certo() {
        let (port, _reqs, h) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", concat!(
                    r#"<trt:Profiles token="hik16"><tt:VideoSourceConfiguration><tt:SourceToken>S16</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z16"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="hik1"><tt:VideoSourceConfiguration><tt:SourceToken>S1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                ).into())
            } else if req.contains("GetStreamUri") && req.contains("hik16") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1:554/Streaming/Channels/1602</tt:Uri></trt:MediaUri>".into())
            } else if req.contains("GetStreamUri") && req.contains("hik1") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1:554/streaming/channels/101?transportmode=unicast</tt:Uri></trt:MediaUri>".into())
            } else if req.contains("GetNodes") {
                ("200 OK", NODES_ZOOM.into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });

        let mut p16 = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        p16.connect(16, false, &|| false).unwrap();
        assert_eq!(p16.profile(), "hik16");

        let mut p1 = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        p1.connect(1, false, &|| false).unwrap();
        assert_eq!(p1.profile(), "hik1");

        shutdown(port, h);
    }

    #[test]
    fn dvr_que_repete_o_mesmo_canal_em_todos_os_perfis_e_recusado() {
        let (port, _reqs, h) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", concat!(
                    r#"<trt:Profiles token="a"><tt:VideoSourceConfiguration><tt:SourceToken>S2</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z2"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="b"><tt:VideoSourceConfiguration><tt:SourceToken>S1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                ).into())
            } else if req.contains("GetStreamUri") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1/cam/realmonitor?channel=1&amp;subtype=0</tt:Uri></trt:MediaUri>".into())
            } else {
                ("200 OK", NODES_ZOOM.into())
            }
        });
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        let err = p.connect(1, false, &|| false).unwrap_err();
        shutdown(port, h);
        assert_eq!(err, "Não deu para confirmar qual câmera é a do canal 1; PTZ não liberado.");
    }

    #[test]
    fn canal_inexistente_falha_e_nao_envia_continuous_move() {
        let (port, reqs, h) = serve_onvif(false);
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        let err = p.connect(5, false, &|| false).unwrap_err();
        assert_eq!(err, "Não deu para confirmar qual câmera é a do canal 5; PTZ não liberado.");
        shutdown(port, h);
        let log = reqs.lock().unwrap();
        assert!(!log.iter().any(|r| r.contains("ContinuousMove")));
    }

    #[test]
    fn camera_unica_sem_canal_na_uri_nao_chama_get_stream_uri() {
        let (port, reqs, h) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", concat!(
                    r#"<trt:Profiles token="main"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="sub"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                ).into())
            } else if req.contains("GetNodes") {
                ("200 OK", NODES_ZOOM.into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });

        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        p.connect(1, true, &|| false).unwrap();
        assert_eq!(p.profile(), "main");
        shutdown(port, h);

        let log = reqs.lock().unwrap();
        assert!(!log.iter().any(|r| r.contains("GetStreamUri")));
    }

    #[test]
    fn single_com_duas_fontes_exige_canal() {
        let (port, reqs, h) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", concat!(
                    r#"<trt:Profiles token="cam_a"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="cam_b"><tt:VideoSourceConfiguration><tt:SourceToken>V2</tt:SourceToken></tt:VideoSourceConfiguration></trt:Profiles>"#,
                ).into())
            } else if req.contains("GetStreamUri") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1/live/stream</tt:Uri></trt:MediaUri>".into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });

        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        let err = p.connect(1, true, &|| false).unwrap_err();
        assert_eq!(err, "Não deu para confirmar qual câmera é a do canal 1; PTZ não liberado.");
        shutdown(port, h);

        let log = reqs.lock().unwrap();
        assert!(log.iter().any(|r| r.contains("GetStreamUri")));
        assert!(!log.iter().any(|r| r.contains("ContinuousMove")));
    }

    #[test]
    fn cancelamento_interrompe_connect() {
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_srv = cancel.clone();
        let (port, reqs, h) = serve_custom(move |port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                cancel_srv.store(true, Ordering::SeqCst);
                ("200 OK", concat!(
                    r#"<trt:Profiles token="p1"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p2"><tt:VideoSourceConfiguration><tt:SourceToken>V2</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z2"/></trt:Profiles>"#,
                ).into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });

        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        let err = p.connect(2, false, &|| cancel.load(Ordering::SeqCst)).unwrap_err();
        assert!(err.contains("cancelada"));
        shutdown(port, h);

        let log = reqs.lock().unwrap();
        assert!(!log.iter().any(|r| r.contains("GetStreamUri")));
        assert!(!log.iter().any(|r| r.contains("GetNodes")));
    }

    #[test]
    fn xaddr_mesmo_host_com_porta_diferente_usa_porta_do_xaddr() {
        let (svc_port, svc_reqs, h_svc) = serve_custom(|_port, req| {
            if req.contains("GetProfiles") {
                ("200 OK", r#"<trt:Profiles token="p_ok"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#.into())
            } else if req.contains("GetNodes") {
                ("200 OK", NODES_ZOOM.into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });
        let (dev_port, _dev_reqs, h_dev) = serve_custom(move |_port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", format!("<tt:Media><tt:XAddr>http://127.0.0.1:{svc_port}/onvif/media</tt:XAddr></tt:Media><tt:PTZ><tt:XAddr>http://127.0.0.1:{svc_port}/onvif/ptz</tt:XAddr></tt:PTZ>"))
            } else {
                ("500 Internal Server Error", "porta errada".into())
            }
        });

        let mut p = Ptz::new_with_port("127.0.0.1", dev_port, "u", "pw");
        p.connect(1, true, &|| false).unwrap();
        p.mv(0.3, 0.0, 0.0).unwrap();
        p.stop().unwrap();

        shutdown(dev_port, h_dev);
        shutdown(svc_port, h_svc);

        let log = svc_reqs.lock().unwrap();
        assert!(log.iter().any(|r| r.contains("GetProfiles")));
        assert!(log.iter().any(|r| r.contains("GetNodes")));
        assert!(log.iter().any(|r| r.contains("ContinuousMove")));
        assert!(log.iter().any(|r| r.contains("<Stop ")));
    }

    #[test]
    fn xaddr_outro_host_mantem_host_e_porta_cadastrados() {
        let (port, reqs, h) = serve_custom(|_port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", "<tt:Media><tt:XAddr>http://192.168.99.99:9999/onvif/media</tt:XAddr></tt:Media><tt:PTZ><tt:XAddr>http://10.255.255.1:8888/onvif/ptz</tt:XAddr></tt:PTZ>".into())
            } else if req.contains("GetProfiles") {
                ("200 OK", r#"<trt:Profiles token="nat_p"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration><tt:PTZConfiguration token="z1"/></trt:Profiles>"#.into())
            } else if req.contains("GetNodes") {
                ("200 OK", NODES_ZOOM.into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });

        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        p.connect(1, true, &|| false).unwrap();
        p.mv(0.2, 0.0, 0.0).unwrap();
        p.stop().unwrap();

        shutdown(port, h);

        let log = reqs.lock().unwrap();
        assert!(log.iter().any(|r| r.contains("GetProfiles")));
        assert!(log.iter().any(|r| r.contains("ContinuousMove")));
        assert!(log.iter().any(|r| r.contains("<Stop ")));
        // Porta padrão 80 quando XAddr http tem mesmo host sem porta; HTTPS mantém porta original
        assert_eq!(
            xaddr("<tt:Media><tt:XAddr>http://127.0.0.1/onvif/media</tt:XAddr></tt:Media>", "Media", "127.0.0.1", 8080),
            Some((80, "/onvif/media".into()))
        );
        assert_eq!(
            xaddr("<tt:Media><tt:XAddr>https://127.0.0.1:443/onvif/media</tt:XAddr></tt:Media>", "Media", "127.0.0.1", 8080),
            Some((8080, "/onvif/media".into()))
        );
    }

    #[test]
    fn erro_conexao_informa_host_porta_sem_senha() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut p = Ptz::new_with_port("127.0.0.1", closed_port, "u", "segredo_super_oculto");
        let err = p.connect(1, true, &|| false).unwrap_err();
        assert!(err.contains(&format!("Sem resposta ONVIF em 127.0.0.1:{closed_port}")), "erro inesperado: {err}");
        assert!(!err.contains("segredo_super_oculto"));
    }

    #[test]
    fn sem_ptz_e_erro_isolado_vs_auth_em_get_stream_uri() {
        let (port, _reqs, h) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", r#"<trt:Profiles token="only_video"><tt:VideoSourceConfiguration><tt:SourceToken>V1</tt:SourceToken></tt:VideoSourceConfiguration></trt:Profiles>"#.into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        assert_eq!(p.connect(1, true, &|| false).unwrap_err(), "Nenhuma câmera com PTZ foi informada por este aparelho.");
        shutdown(port, h);

        // Erro HTTP 500 isolado no primeiro candidato não derruba a busca
        let (port2, reqs2, h2) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", concat!(
                    r#"<trt:Profiles token="p_err"><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p_ok"><tt:PTZConfiguration token="z2"/></trt:Profiles>"#,
                ).into())
            } else if req.contains("GetStreamUri") && req.contains("p_err") {
                ("500 Internal Server Error", "falha isolada".into())
            } else if req.contains("GetStreamUri") && req.contains("p_ok") {
                ("200 OK", "<trt:MediaUri><tt:Uri>rtsp://10.0.0.1/cam/realmonitor?channel=3&amp;subtype=0</tt:Uri></trt:MediaUri>".into())
            } else if req.contains("GetNodes") {
                ("200 OK", NODES_ZOOM.into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });
        let mut p = Ptz::new_with_port("127.0.0.1", port2, "u", "pw");
        p.connect(3, false, &|| false).unwrap();
        assert_eq!(p.profile(), "p_ok");
        shutdown(port2, h2);
        assert_eq!(reqs2.lock().unwrap().iter().filter(|r| r.contains("GetStreamUri")).count(), 2);

        // 401 interrompe imediatamente sem consultar o próximo candidato
        let (port3, reqs3, h3) = serve_custom(|port, req| {
            if req.contains("GetSystemDateAndTime") {
                ("200 OK", TIME_OK.into())
            } else if req.contains("GetCapabilities") {
                ("200 OK", caps_local(port))
            } else if req.contains("GetProfiles") {
                ("200 OK", concat!(
                    r#"<trt:Profiles token="p1"><tt:PTZConfiguration token="z1"/></trt:Profiles>"#,
                    r#"<trt:Profiles token="p2"><tt:PTZConfiguration token="z2"/></trt:Profiles>"#,
                ).into())
            } else if req.contains("GetStreamUri") {
                ("401 Unauthorized", "NotAuthorized".into())
            } else {
                ("200 OK", "<ok/>".into())
            }
        });
        let mut p = Ptz::new_with_port("127.0.0.1", port3, "u", "pw");
        let err = p.connect(1, false, &|| false).unwrap_err();
        assert!(err.contains("Usuário ou senha recusados"));
        shutdown(port3, h3);
        assert_eq!(reqs3.lock().unwrap().iter().filter(|r| r.contains("GetStreamUri")).count(), 1);
    }
}
