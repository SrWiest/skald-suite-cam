use md5::Md5;
use rand::Rng;
use regex::Regex;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::OnceLock;
use std::time::Duration;

use crate::model::{Device, MAX_CANAIS};

const MAX_BODY: u64 = 1024 * 1024;
pub const AUTH_ERR: &str = "Usuário ou senha recusados pelo aparelho.";

pub fn fetch(d: &Device) -> Result<BTreeMap<u32, String>, String> {
    fetch_on(d, 80)
}

fn fetch_on(d: &Device, http_port: u16) -> Result<BTreeMap<u32, String>, String> {
    match d.brand.to_ascii_lowercase().as_str() {
        "dahua" | "intelbras" => fetch_dahua(d, http_port),
        "hikvision" => fetch_hikvision(d, http_port),
        _ => Err(format!("Marca não suportada: {}", d.brand)),
    }
}

fn fetch_dahua(d: &Device, http_port: u16) -> Result<BTreeMap<u32, String>, String> {
    let (status, body) = get_digest(
        d,
        http_port,
        "/cgi-bin/configManager.cgi?action=getConfig&name=ChannelTitle",
    )?;
    if status != 200 {
        return Err(format!("Erro HTTP {status}"));
    }
    Ok(parse_dahua(&body))
}

fn fetch_hikvision(d: &Device, http_port: u16) -> Result<BTreeMap<u32, String>, String> {
    let (status1, body1) = get_digest(d, http_port, "/ISAPI/System/Video/inputs/channels")?;
    if status1 == 200 {
        let (seen, names) = parse_hik_channels(&body1, false);
        if seen > 0 {
            // shortcut: não misturar com InputProxy pois em DVR híbrido o id IP não é o número do canal RTSP
            return Ok(names);
        }
    }
    let (status2, body2) = get_digest(d, http_port, "/ISAPI/ContentMgmt/InputProxy/channels")?;
    if status2 == 200 {
        let (_, names) = parse_hik_channels(&body2, true);
        return Ok(names);
    }
    if status1 == 200 {
        return Ok(BTreeMap::new());
    }
    Err(format!("Erro HTTP {status2}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HashAlg {
    Md5,
    Sha256,
}

impl HashAlg {
    fn name(self) -> &'static str {
        match self {
            Self::Md5 => "MD5",
            Self::Sha256 => "SHA-256",
        }
    }

    fn hex(self, data: &str) -> String {
        match self {
            Self::Md5 => to_hex(&Md5::digest(data.as_bytes())),
            Self::Sha256 => to_hex(&Sha256::digest(data.as_bytes())),
        }
    }
}

struct DigestChallenge {
    realm: String,
    nonce: String,
    opaque: Option<String>,
    alg: HashAlg,
    send_alg: bool,
    qop_auth: bool,
}

fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

fn is_token_byte(b: u8) -> bool {
    b.is_ascii_graphic()
        && !matches!(
            b,
            b'(' | b')'
                | b'<'
                | b'>'
                | b'@'
                | b','
                | b';'
                | b':'
                | b'\\'
                | b'"'
                | b'/'
                | b'['
                | b']'
                | b'?'
                | b'='
                | b'{'
                | b'}'
        )
}

fn parse_challenges(header: &str) -> Vec<(String, Vec<(String, String)>)> {
    let bytes = header.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut out: Vec<(String, Vec<(String, String)>)> = Vec::new();

    while i < len {
        while i < len && matches!(bytes[i], b' ' | b'\t' | b',') {
            i += 1;
        }
        if i >= len {
            break;
        }
        let start = i;
        while i < len && is_token_byte(bytes[i]) {
            i += 1;
        }
        if i == start {
            i += 1;
            continue;
        }
        let tok = header[start..i].to_ascii_lowercase();
        while i < len && matches!(bytes[i], b' ' | b'\t') {
            i += 1;
        }
        if i < len && bytes[i] == b'=' {
            i += 1;
            while i < len && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            let val = if i < len && bytes[i] == b'"' {
                i += 1;
                let mut v = String::new();
                while i < len {
                    let ch = header[i..].chars().next().unwrap();
                    i += ch.len_utf8();
                    if ch == '"' {
                        break;
                    }
                    if ch == '\\' && i < len {
                        let esc = header[i..].chars().next().unwrap();
                        i += esc.len_utf8();
                        v.push(esc);
                    } else {
                        v.push(ch);
                    }
                }
                v
            } else {
                let vstart = i;
                while i < len && bytes[i] != b',' {
                    i += 1;
                }
                header[vstart..i].trim_end().to_string()
            };
            if let Some((_, params)) = out.last_mut() {
                params.push((tok, val));
            }
        } else {
            out.push((tok, Vec::new()));
        }
    }
    out
}

fn has_header_ctrl(s: &str) -> bool {
    s.bytes().any(|b| b < 0x20 || b == 0x7f)
}

fn select_digest_challenge(headers: &[&str]) -> Option<DigestChallenge> {
    let mut best: Option<DigestChallenge> = None;
    for hdr in headers {
        for (scheme, params) in parse_challenges(hdr) {
            if scheme != "digest" {
                continue;
            }
            let mut realm: Option<String> = None;
            let mut nonce: Option<String> = None;
            let mut opaque: Option<String> = None;
            let mut algorithm: Option<String> = None;
            let mut qop: Option<String> = None;
            for (k, v) in params {
                match k.as_str() {
                    "realm" => realm = Some(v),
                    "nonce" => nonce = Some(v),
                    "opaque" => opaque = Some(v),
                    "algorithm" => algorithm = Some(v),
                    "qop" => qop = Some(v),
                    _ => {}
                }
            }
            let (Some(realm), Some(nonce)) = (realm, nonce) else {
                continue;
            };
            if nonce.is_empty()
                || has_header_ctrl(&realm)
                || has_header_ctrl(&nonce)
                || opaque.as_deref().is_some_and(has_header_ctrl)
            {
                continue;
            }
            let (alg, send_alg) = match algorithm.as_deref() {
                None => (HashAlg::Md5, false),
                Some(a) if a.eq_ignore_ascii_case("md5") => (HashAlg::Md5, true),
                Some(a) if a.eq_ignore_ascii_case("sha-256") => (HashAlg::Sha256, true),
                Some(_) => continue,
            };
            let qop_auth = match qop.as_deref() {
                None => false,
                Some(q) => {
                    if q.split(',').any(|p| p.trim().eq_ignore_ascii_case("auth")) {
                        true
                    } else {
                        continue;
                    }
                }
            };
            let cand = DigestChallenge {
                realm,
                nonce,
                opaque,
                alg,
                send_alg,
                qop_auth,
            };
            if cand.alg == HashAlg::Sha256 {
                return Some(cand);
            }
            if best.is_none() {
                best = Some(cand);
            }
        }
    }
    best
}

fn quote_param(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        if ch == '\\' || ch == '"' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

#[allow(clippy::too_many_arguments)]
fn digest_response(
    alg: HashAlg,
    user: &str,
    realm: &str,
    pass: &str,
    uri: &str,
    nonce: &str,
    qop_auth: bool,
    nc: &str,
    cnonce: &str,
) -> String {
    let ha1 = alg.hex(&format!("{user}:{realm}:{pass}"));
    let ha2 = alg.hex(&format!("GET:{uri}"));
    if qop_auth {
        alg.hex(&format!("{ha1}:{nonce}:{nc}:{cnonce}:auth:{ha2}"))
    } else {
        alg.hex(&format!("{ha1}:{nonce}:{ha2}"))
    }
}

fn build_auth_header(
    ch: &DigestChallenge,
    user: &str,
    pass: &str,
    uri: &str,
    nc: &str,
    cnonce: &str,
) -> String {
    let resp = digest_response(
        ch.alg,
        user,
        &ch.realm,
        pass,
        uri,
        &ch.nonce,
        ch.qop_auth,
        nc,
        cnonce,
    );
    let mut out = format!(
        "Digest username={}, realm={}, nonce={}, uri={}, response=\"{resp}\"",
        quote_param(user),
        quote_param(&ch.realm),
        quote_param(&ch.nonce),
        quote_param(uri),
    );
    if ch.send_alg {
        let _ = write!(out, ", algorithm={}", ch.alg.name());
    }
    if let Some(op) = &ch.opaque {
        let _ = write!(out, ", opaque={}", quote_param(op));
    }
    if ch.qop_auth {
        let _ = write!(out, ", qop=auth, nc={nc}, cnonce={}", quote_param(cnonce));
    }
    out
}

fn read_body(body: &mut ureq::Body) -> Result<String, String> {
    let bytes = body
        .with_config()
        .limit(MAX_BODY)
        .read_to_vec()
        .map_err(|_| "Falha ao ler resposta do aparelho.".to_string())?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn get_digest(d: &Device, http_port: u16, path: &str) -> Result<(u16, String), String> {
    if has_header_ctrl(&d.user) {
        return Err("Usuário contém caractere inválido.".into());
    }
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(5)))
        .http_status_as_error(false)
        .max_redirects(0)
        .proxy(None) // aparelho é da rede local: credencial não passa por proxy do sistema
        .build()
        .into();
    let url = format!("http://{}:{}{}", d.ip, http_port, path);
    let mut resp = agent
        .get(&url)
        .call()
        .map_err(|e| format!("Sem resposta HTTP em {}:{}: {e}", d.ip, http_port))?;
    let status = resp.status().as_u16();
    if status != 401 {
        let body = if status == 200 {
            read_body(resp.body_mut())?
        } else {
            String::new()
        };
        return Ok((status, body));
    }
    let headers: Vec<&str> = resp
        .headers()
        .get_all("www-authenticate")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    let Some(ch) = select_digest_challenge(&headers) else {
        return Err("O aparelho não oferece autenticação Digest.".into());
    };
    let mut rnd = [0u8; 16];
    rand::rng().fill_bytes(&mut rnd);
    let cnonce = to_hex(&rnd);
    let auth = build_auth_header(&ch, &d.user, &d.pass, path, "00000001", &cnonce);
    drop(resp);

    let mut resp2 = agent
        .get(&url)
        .header("Authorization", &auth)
        .call()
        .map_err(|e| format!("Sem resposta HTTP em {}:{}: {e}", d.ip, http_port))?;
    let status2 = resp2.status().as_u16();
    if status2 == 401 || status2 == 403 {
        return Err(AUTH_ERR.into());
    }
    let body = if status2 == 200 {
        read_body(resp2.body_mut())?
    } else {
        String::new()
    };
    Ok((status2, body))
}

fn parse_dahua(body: &str) -> BTreeMap<u32, String> {
    let mut out = BTreeMap::new();
    for line in body.lines() {
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let k = k.trim();
        let k = k.strip_prefix("table.").unwrap_or(k);
        let Some(rest) = k.strip_prefix("ChannelTitle[") else {
            continue;
        };
        let Some(idx_s) = rest.strip_suffix("].Name") else {
            continue;
        };
        if idx_s.is_empty() || !idx_s.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let Ok(idx) = idx_s.parse::<u32>() else {
            continue;
        };
        let Some(ch) = idx.checked_add(1) else {
            continue;
        };
        if let Some(name) = clean_name(ch, v) {
            out.insert(ch, name);
        }
    }
    out
}

fn parse_hik_channels(xml: &str, proxy: bool) -> (usize, BTreeMap<u32, String>) {
    static RE_VIDEO: OnceLock<Regex> = OnceLock::new();
    static RE_PROXY: OnceLock<Regex> = OnceLock::new();
    static RE_ID: OnceLock<Regex> = OnceLock::new();
    static RE_NAME: OnceLock<Regex> = OnceLock::new();

    let re_blk = if proxy {
        RE_PROXY.get_or_init(|| {
            Regex::new(r"(?s)<(?:[A-Za-z0-9_-]+:)?InputProxyChannel\b(?:[^/>]|/[^>])*>(.*?)</(?:[A-Za-z0-9_-]+:)?InputProxyChannel>").unwrap()
        })
    } else {
        RE_VIDEO.get_or_init(|| {
            Regex::new(r"(?s)<(?:[A-Za-z0-9_-]+:)?VideoInputChannel\b(?:[^/>]|/[^>])*>(.*?)</(?:[A-Za-z0-9_-]+:)?VideoInputChannel>").unwrap()
        })
    };
    let re_id = RE_ID.get_or_init(|| {
        Regex::new(r"(?s)<(?:[A-Za-z0-9_-]+:)?id\b(?:[^/>]|/[^>])*(?:/>|>([^<]*)</(?:[A-Za-z0-9_-]+:)?id>)").unwrap()
    });
    let re_name = RE_NAME.get_or_init(|| {
        Regex::new(r"(?s)<(?:[A-Za-z0-9_-]+:)?name\b(?:[^/>]|/[^>])*(?:/>|>([^<]*)</(?:[A-Za-z0-9_-]+:)?name>)").unwrap()
    });

    let mut seen = 0usize;
    let mut out = BTreeMap::new();
    for cap in re_blk.captures_iter(xml) {
        let blk = &cap[1];
        let Some(id_raw) = re_id.captures(blk).and_then(|m| m.get(1)).map(|m| m.as_str()) else {
            continue;
        };
        let Ok(ch) = crate::onvif::unesc(id_raw).trim().parse::<u32>() else {
            continue;
        };
        if ch == 0 || ch > MAX_CANAIS {
            continue;
        }
        seen += 1;
        if let Some(name_raw) = re_name.captures(blk).and_then(|m| m.get(1)).map(|m| m.as_str()) {
            let unescaped = crate::onvif::unesc(name_raw);
            if let Some(name) = clean_name(ch, &unescaped) {
                out.insert(ch, name);
            }
        }
    }
    (seen, out)
}

fn clean_name(ch: u32, raw: &str) -> Option<String> {
    static RE_DEFAULT: OnceLock<Regex> = OnceLock::new();
    if ch == 0 || ch > MAX_CANAIS {
        return None;
    }
    let cleaned: String = raw
        .chars()
        .filter(|c| !c.is_control())
        .map(|c| if c == '|' { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    let limited: String = trimmed.chars().take(64).collect();
    let name = limited.trim_end().to_string();
    if name.is_empty() {
        return None;
    }
    let re = RE_DEFAULT.get_or_init(|| {
        Regex::new(r"(?i)^(?:ip\s*)?(?:cam|camera|câmera|canal|channel|ch)?\s*[-_]?\s*0*(\d+)$")
            .unwrap()
    });
    if let Some(m) = re.captures(&name)
        && m[1].parse::<u32>() == Ok(ch)
    {
        return None;
    }
    Some(name)
}

#[cfg(test)]
mod t {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    fn dev(brand: &str) -> Device {
        Device {
            name: "Teste".into(),
            typ: "dvr".into(),
            ip: "127.0.0.1".into(),
            user: "admin".into(),
            pass: "segredo123".into(),
            max: 16,
            port: 554,
            brand: brand.into(),
        }
    }

    fn read_http_request(s: &mut std::net::TcpStream) -> String {
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = s.read(&mut buf).unwrap_or(0);
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if raw.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        String::from_utf8_lossy(&raw).into_owned()
    }

    fn serve_raw(
        handler: impl Fn(&str, usize) -> String + Send + 'static,
    ) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let reqs = Arc::new(Mutex::new(Vec::new()));
        let reqs_c = reqs.clone();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut s = stream;
                let req = read_http_request(&mut s);
                if req.starts_with("GET /__shutdown") {
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    break;
                }
                let idx = {
                    let mut g = reqs_c.lock().unwrap();
                    let n = g.len();
                    g.push(req.clone());
                    n
                };
                let resp = handler(&req, idx);
                let _ = s.write_all(resp.as_bytes());
            }
        });
        (port, reqs, handle)
    }

    fn shutdown(port: u16, h: std::thread::JoinHandle<()>) {
        let _ = ureq::get(&format!("http://127.0.0.1:{port}/__shutdown")).call();
        h.join().unwrap();
    }

    fn header_value<'a>(req: &'a str, name: &str) -> Option<&'a str> {
        for line in req.lines().skip(1) {
            if let Some((k, v)) = line.split_once(':')
                && k.trim().eq_ignore_ascii_case(name)
            {
                return Some(v.trim());
            }
        }
        None
    }

    #[test]
    fn digest_vetor_rfc2617() {
        let resp = digest_response(
            HashAlg::Md5,
            "Mufasa",
            "testrealm@host.com",
            "Circle Of Life",
            "/dir/index.html",
            "dcd98b7102dd2f0e8b11d0f600bfb0c093",
            true,
            "00000001",
            "0a4f113b",
        );
        assert_eq!(resp, "6629fae49393a05397450978507c4ef1");
    }

    #[test]
    fn dahua_digest_completo_e_parse() {
        let realm = "Login to DVR, \"1\"";
        let nonce = "a1b2c3d4e5f6";
        let opaque = "op,99";
        let expected_uri = "/cgi-bin/configManager.cgi?action=getConfig&name=ChannelTitle";
        let user = r#"ad"m\in"#;
        let pass = "s3nha!";
        let mut d = dev("dahua");
        d.user = user.into();
        d.pass = pass.into();

        let (port, reqs, h) = serve_raw(move |req, _| {
            let Some(auth) = header_value(req, "Authorization") else {
                return format!(
                    "HTTP/1.1 401 Unauthorized\r\n\
                     WWW-Authenticate: Basic realm=\"ignored\"\r\n\
                     WWW-Authenticate: Digest realm=\"Login to DVR, \\\"1\\\"\", nonce=\"{nonce}\", qop=\"auth,auth-int\", opaque=\"{opaque}\", algorithm=MD5\r\n\
                     Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
            };
            let challenges = parse_challenges(auth);
            assert_eq!(challenges.len(), 1);
            assert_eq!(challenges[0].0, "digest");
            let map: BTreeMap<String, String> = challenges[0].1.iter().cloned().collect();
            assert_eq!(map.get("username").map(String::as_str), Some(user));
            assert_eq!(map.get("realm").map(String::as_str), Some(realm));
            assert_eq!(map.get("nonce").map(String::as_str), Some(nonce));
            assert_eq!(map.get("uri").map(String::as_str), Some(expected_uri));
            assert_eq!(map.get("qop").map(String::as_str), Some("auth"));
            assert_eq!(map.get("nc").map(String::as_str), Some("00000001"));
            assert_eq!(map.get("opaque").map(String::as_str), Some(opaque));
            assert_eq!(map.get("algorithm").map(String::as_str), Some("MD5"));
            let cnonce = map.get("cnonce").unwrap();
            assert!(!cnonce.is_empty());
            let expected_resp = digest_response(
                HashAlg::Md5,
                user,
                realm,
                pass,
                expected_uri,
                nonce,
                true,
                "00000001",
                cnonce,
            );
            assert_eq!(map.get("response").map(String::as_str), Some(expected_resp.as_str()));

            let body = "table.ChannelTitle[0].Name=Portaria Principal\r\n\
                        ChannelTitle[1].Name=CAM 2\r\n\
                        table.ChannelTitle[2].Name=Garagem|Fundos\r\n\
                        table.ChannelTitle[2].SerialNo=XYZ\r\n\
                        table.Other[3].Name=Ignorar\r\n";
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        });

        let res = fetch_on(&d, port).unwrap();
        shutdown(port, h);

        assert_eq!(reqs.lock().unwrap().len(), 2);
        assert_eq!(res.get(&1).map(String::as_str), Some("Portaria Principal"));
        assert!(!res.contains_key(&2));
        assert_eq!(res.get(&3).map(String::as_str), Some("Garagem Fundos"));
        assert_eq!(res.len(), 2);
    }

    #[test]
    fn senha_recusada_faz_exatamente_dois_pedidos() {
        let (port, reqs, h) = serve_raw(|_, _| {
            "HTTP/1.1 401 Unauthorized\r\n\
             WWW-Authenticate: Digest realm=\"cam\", nonce=\"n1\", qop=\"auth\"\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n"
                .into()
        });
        let err = fetch_on(&dev("hikvision"), port).unwrap_err();
        shutdown(port, h);

        assert_eq!(err, AUTH_ERR);
        assert!(!err.contains("segredo123"));
        assert_eq!(reqs.lock().unwrap().len(), 2);
    }

    #[test]
    fn servidor_so_basic_recusa_sem_enviar_authorization() {
        let (port, reqs, h) = serve_raw(|_, _| {
            "HTTP/1.1 401 Unauthorized\r\n\
             WWW-Authenticate: Basic realm=\"DVR\"\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n"
                .into()
        });
        let err = fetch_on(&dev("intelbras"), port).unwrap_err();
        shutdown(port, h);

        assert!(!err.contains("segredo123"));
        let log = reqs.lock().unwrap();
        assert_eq!(log.len(), 1);
        assert!(header_value(&log[0], "Authorization").is_none());
    }

    #[test]
    fn hikvision_analogico_com_namespace_e_entidades() {
        let (port, reqs, h) = serve_raw(|req, _| {
            assert!(req.starts_with("GET /ISAPI/System/Video/inputs/channels "));
            let body = r#"<?xml version="1.0" encoding="UTF-8"?>
<ns:VideoInputChannelList xmlns:ns="http://www.hikvision.com/ver20/XMLSchema">
  <ns:VideoInputChannel version="2.0">
    <ns:id>1</ns:id>
    <ns:name>Entrada &amp; &quot;Hall&quot;</ns:name>
  </ns:VideoInputChannel>
  <ns:VideoInputChannel version="2.0">
    <ns:id>2</ns:id>
    <ns:name>Camera 02</ns:name>
  </ns:VideoInputChannel>
</ns:VideoInputChannelList>"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        });
        let res = fetch_on(&dev("hikvision"), port).unwrap();
        shutdown(port, h);

        assert_eq!(reqs.lock().unwrap().len(), 1);
        assert_eq!(res.get(&1).map(String::as_str), Some("Entrada & \"Hall\""));
        assert!(!res.contains_key(&2));
        assert_eq!(res.len(), 1);
    }

    #[test]
    fn hikvision_nvr_fallback_para_input_proxy() {
        let (port, reqs, h) = serve_raw(|req, _| {
            if req.starts_with("GET /ISAPI/System/Video/inputs/channels ") {
                return "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .into();
            }
            assert!(req.starts_with("GET /ISAPI/ContentMgmt/InputProxy/channels "));
            let body = r#"<?xml version="1.0" encoding="UTF-8"?>
<InputProxyChannelList version="2.0" xmlns="http://www.hikvision.com/ver20/XMLSchema">
  <InputProxyChannel>
    <id>1</id>
    <name>Frente Loja</name>
    <sourceInputPortDescriptor>
      <id>99</id>
      <name>NomeSubBloco</name>
    </sourceInputPortDescriptor>
  </InputProxyChannel>
  <InputProxyChannel>
    <id>4</id>
    <name/>
    <sourceInputPortDescriptor>
      <name>NaoUsar</name>
    </sourceInputPortDescriptor>
  </InputProxyChannel>
</InputProxyChannelList>"#;
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
        });
        let res = fetch_on(&dev("hikvision"), port).unwrap();
        shutdown(port, h);

        assert_eq!(reqs.lock().unwrap().len(), 2);
        assert_eq!(res.get(&1).map(String::as_str), Some("Frente Loja"));
        assert!(!res.contains_key(&4));
        assert!(!res.contains_key(&99));
        assert_eq!(res.len(), 1);
    }

    #[test]
    fn digest_sha256_e_sem_qop() {
        let realm = "nvr";
        let nonce = "deadbeef";
        let uri = "/cgi-bin/configManager.cgi?action=getConfig&name=ChannelTitle";
        let d = dev("dahua");
        let user = d.user.clone();
        let pass = d.pass.clone();

        let (port, _, h) = serve_raw(move |req, _| {
            let Some(auth) = header_value(req, "Authorization") else {
                return format!(
                    "HTTP/1.1 401 Unauthorized\r\n\
                     WWW-Authenticate: Digest realm=\"{realm}\", nonce=\"{nonce}\", algorithm=SHA-256\r\n\
                     Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
            };
            let challenges = parse_challenges(auth);
            let map: BTreeMap<String, String> = challenges[0].1.iter().cloned().collect();
            assert_eq!(map.get("algorithm").map(String::as_str), Some("SHA-256"));
            assert!(!map.contains_key("qop"));
            assert!(!map.contains_key("nc"));
            assert!(!map.contains_key("cnonce"));
            let expected =
                digest_response(HashAlg::Sha256, &user, realm, &pass, uri, nonce, false, "", "");
            assert_eq!(map.get("response").map(String::as_str), Some(expected.as_str()));
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into()
        });
        let res = fetch_on(&d, port).unwrap();
        shutdown(port, h);
        assert!(res.is_empty());
    }

    #[test]
    fn limpeza_de_nomes() {
        assert_eq!(clean_name(3, "CAM 3"), None);
        assert_eq!(clean_name(5, "CAM 3"), Some("CAM 3".into()));
        assert_eq!(clean_name(3, "  CÂMERA_003\r\n"), None);
        assert_eq!(clean_name(3, "IP Camera - 03"), None);
        assert_eq!(clean_name(3, "ch3"), None);
        assert_eq!(clean_name(3, "03"), None);
        assert_eq!(clean_name(0, "Entrada"), None);
        assert_eq!(clean_name(MAX_CANAIS + 1, "Entrada"), None);
        assert_eq!(clean_name(1, "   \x00\x07\t  "), None);
        assert_eq!(clean_name(1, "Portão|Sul\x00"), Some("Portão Sul".into()));

        let longo = "á".repeat(70);
        let limpo = clean_name(1, &longo).unwrap();
        assert_eq!(limpo.chars().count(), 64);
    }
}
