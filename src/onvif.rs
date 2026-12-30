use base64::{engine::general_purpose::STANDARD as B64, Engine};
use rand::Rng;
use regex::Regex;
use sha1::{Digest, Sha1};
use std::time::Duration;

const ENV: &str = r#"<?xml version="1.0" encoding="UTF-8"?><s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:tt="http://www.onvif.org/ver10/schema">"#;

pub struct Ptz {
    host: String,
    port: u16,
    user: String,
    pass: String,
    skew_s: i64,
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
            ptz_path: String::new(),
            profile: String::new(),
            has_zoom: false,
        }
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn profile(&self) -> &str {
        &self.profile
    }

    pub fn connect(&mut self, profile: &str) -> Result<(), String> {
        if profile.trim().is_empty() {
            return Err("Perfil PTZ não confirmado.".into());
        }
        let dev = "/onvif/device_service";
        let time = self.post(dev, r#"<GetSystemDateAndTime xmlns="http://www.onvif.org/ver10/device/wsdl"/>"#, false)?;
        let re = Regex::new(r"(?s)UTCDateTime>.*?Hour>(\d+)<.*?Minute>(\d+)<.*?Second>(\d+)<.*?Year>(\d+)<.*?Month>(\d+)<.*?Day>(\d+)<").unwrap();
        if let Some(m) = re.captures(&time) {
            let n = |i: usize| m[i].parse::<u32>().unwrap_or(0);
            if let Some(cam) = chrono::NaiveDate::from_ymd_opt(n(4) as i32, n(5), n(6)).and_then(|d| d.and_hms_opt(n(1), n(2), n(3))) {
                self.skew_s = cam.and_utc().timestamp() - chrono::Utc::now().timestamp();
            }
        }
        let caps = self.post(dev, r#"<GetCapabilities xmlns="http://www.onvif.org/ver10/device/wsdl"><Category>All</Category></GetCapabilities>"#, true)?;
        let media = xaddr(&caps, "Media");
        let ptz = xaddr(&caps, "PTZ");
        let (Some(media), Some(ptz)) = (media, ptz) else { return Err("A câmera não informa serviço PTZ por ONVIF.".into()) };
        self.ptz_path = ptz;
        let profs = self.post(&media, r#"<GetProfiles xmlns="http://www.onvif.org/ver10/media/wsdl"/>"#, true)?;
        if !profile_has_ptz(&profs, profile) {
            return Err("Perfil ONVIF informado não encontrado ou sem configuração PTZ.".into());
        }
        self.profile = profile.to_string();
        let path = self.ptz_path.clone();
        self.has_zoom = self.post(&path, r#"<GetNodes xmlns="http://www.onvif.org/ver20/ptz/wsdl"/>"#, true)?.contains("ZoomVelocitySpace");
        Ok(())
    }

    pub fn mv(&self, pan: f64, tilt: f64, zoom: f64) -> Result<(), String> {
        let z = if self.has_zoom { format!(r#"<tt:Zoom x="{zoom}"/>"#) } else { String::new() };
        self.post(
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
            &self.ptz_path,
            &format!(
                r#"<Stop xmlns="http://www.onvif.org/ver20/ptz/wsdl"><ProfileToken>{}</ProfileToken><PanTilt>true</PanTilt>{z}</Stop>"#,
                esc(&self.profile)
            ),
            true,
        )
        .map(|_| ())
    }

    fn post(&self, path: &str, body: &str, auth: bool) -> Result<String, String> {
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
            .build().into();
        let mut r = agent.post(&format!("http://{}:{}{}", self.host, self.port, path))
            .header("Content-Type", "application/soap+xml; charset=utf-8")
            .send(format!("{ENV}{header}<s:Body>{body}</s:Body></s:Envelope>").as_bytes())
            .map_err(|e| e.to_string())?;
        let code = r.status().as_u16();
        let text = r.body_mut().read_to_string().unwrap_or_default();
        if code != 200 {
            return Err(if text.contains("NotAuthorized") || code == 401 { "Usuário ou senha recusados pela câmera.".into() } else { format!("Erro ONVIF HTTP {code}") });
        }
        Ok(text)
    }
}

fn profile_has_ptz(xml: &str, profile: &str) -> bool {
    let re_prof = Regex::new(r#"(?s)<(?:[A-Za-z0-9_]+:)?Profiles\b([^>]*)>(.*?)</(?:[A-Za-z0-9_]+:)?Profiles>"#).unwrap();
    let re_tok = Regex::new(r#"\btoken="([^"]+)""#).unwrap();
    let re_ptz = Regex::new(r#"<(?:[A-Za-z0-9_]+:)?PTZConfiguration\b"#).unwrap();
    for cap in re_prof.captures_iter(xml) {
        let attrs = &cap[1];
        let body = &cap[2];
        if let Some(tok) = re_tok.captures(attrs)
            && &tok[1] == profile
            && re_ptz.is_match(body)
        {
            return true;
        }
    }
    false
}

fn xaddr(caps: &str, service: &str) -> Option<String> {
    Regex::new(&format!(r"(?s)<[^>]*:{service}>\s*<[^>]*XAddr>\s*https?://[^/<]+(/[^<\s]*)")).unwrap()
        .captures(caps).map(|m| m[1].to_string())
}

fn esc(s: &str) -> String { s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;") }

#[cfg(test)]
mod t {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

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

    fn serve_onvif(fail_stop: bool) -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let reqs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let reqs_c = reqs.clone();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut s = stream;
                let req = read_http_request(&mut s);
                reqs_c.lock().unwrap().push(req.clone());
                let (status, body) = if req.contains("GetSystemDateAndTime") {
                    ("200 OK", "<UTCDateTime><Time><Hour>12</Hour><Minute>0</Minute><Second>0</Second></Time><Date><Year>2026</Year><Month>12</Month><Day>27</Day></Date></UTCDateTime>".to_string())
                } else if req.contains("GetCapabilities") {
                    ("200 OK", format!("<tt:Media><tt:XAddr>http://127.0.0.1:{port}/onvif/media</tt:XAddr></tt:Media><tt:PTZ><tt:XAddr>http://127.0.0.1:{port}/onvif/ptz</tt:XAddr></tt:PTZ>"))
                } else if req.contains("GetProfiles") {
                    ("200 OK", r#"<trt:Profiles token="p1_noptz"><trt:Name>P1</trt:Name></trt:Profiles><trt:Profiles token="p2_ptz"><trt:Name>P2</trt:Name><tt:PTZConfiguration token="cfg2"/></trt:Profiles>"#.to_string())
                } else if req.contains("GetNodes") {
                    ("200 OK", "<tptz:Node><tt:SupportedPTZSpaces><tt:ContinuousZoomVelocitySpace/></tt:SupportedPTZSpaces></tptz:Node>".to_string())
                } else if req.contains("Stop") && fail_stop {
                    ("500 Internal Server Error", "fail".to_string())
                } else if req.contains("ShutdownServer") {
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    break;
                } else {
                    ("200 OK", "<ok/>".to_string())
                };
                let resp = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = s.write_all(resp.as_bytes());
            }
        });
        (port, reqs, handle)
    }

    #[test]
    fn connect_exige_token_confirmado_com_ptz_e_mv_envia_timeout() {
        let (port, reqs, h) = serve_onvif(false);
        // token ausente
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        assert!(p.connect("inexistente").is_err());
        // token existente sem PTZConfiguration
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        assert!(p.connect("p1_noptz").is_err());
        // token válido em segundo lugar
        let mut p = Ptz::new_with_port("127.0.0.1", port, "u", "pw");
        p.connect("p2_ptz").unwrap();
        assert_eq!(p.profile(), "p2_ptz");
        p.mv(0.5, 0.0, 0.0).unwrap();
        p.stop().unwrap();

        let _ = ureq::post(&format!("http://127.0.0.1:{port}/onvif/device_service")).send("ShutdownServer");
        h.join().unwrap();

        let log = reqs.lock().unwrap();
        let mv_req = log.iter().find(|r| r.contains("ContinuousMove")).unwrap();
        assert!(mv_req.contains("<ProfileToken>p2_ptz</ProfileToken>"));
        assert!(mv_req.contains("<Timeout>PT1S</Timeout>"));
        let stop_req = log.iter().find(|r| r.contains("<Stop ")).unwrap();
        assert!(stop_req.contains("<ProfileToken>p2_ptz</ProfileToken>"));
    }
}
