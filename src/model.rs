#[derive(Clone, Debug, PartialEq)]
pub struct Device {
    pub name: String,
    pub typ: String, // dvr | nvr | cam
    pub ip: String,
    pub user: String,
    pub pass: String,
    pub max: u32,
    pub port: u16,
    pub brand: String, // dahua | intelbras | hikvision
}

pub const MAX_CANAIS: u32 = 256;
const TIPOS: &[&str] = &["dvr", "nvr", "cam"];
const MARCAS: &[&str] = &["dahua", "intelbras", "hikvision"];
const HEADERS: &[&str] = &[
    "# name|type|ip|user|pass|max_channels|rtsp_port|brand",
    "# name|type|ip|user|pass|max_channels|rtsp_port",
    "# name|type|ip|user|pass|max_channels",
];

pub(crate) fn is_known_header(line: &str) -> bool {
    HEADERS.contains(&line.trim())
}

fn tem_controle_ou_sep(s: &str) -> bool {
    s.contains('|') || s.contains('\r') || s.contains('\n') || s.contains('\0')
}

fn host_valido(s: &str) -> bool {
    if s.is_empty() || tem_controle_ou_sep(s) || s.chars().any(|c| c.is_whitespace()) {
        return false;
    }
    if s.parse::<std::net::Ipv4Addr>().is_ok() {
        return true;
    }
    if s.starts_with('[')
        && s.ends_with(']')
        && s[1..s.len() - 1].parse::<std::net::Ipv6Addr>().is_ok()
    {
        return true;
    }
    if s.len() > 253 || s.ends_with('.') {
        return false;
    }
    let mut algum_nao_digito = false;
    for label in s.split('.') {
        if label.is_empty() || label.len() > 63 {
            return false;
        }
        if label.starts_with('-') || label.ends_with('-') {
            return false;
        }
        if !label.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            return false;
        }
        if label.bytes().any(|b| !b.is_ascii_digit()) {
            algum_nao_digito = true;
        }
    }
    algum_nao_digito
}

fn validate_internal(d: &Device, check_max_ceiling: bool) -> Result<(), String> {
    if tem_controle_ou_sep(&d.name) {
        return Err("nome contém caractere inválido".into());
    }
    let nome = d.name.trim();
    if nome.is_empty() {
        return Err("nome obrigatório".into());
    }
    if d.name != nome {
        return Err("nome não pode iniciar ou terminar com espaço".into());
    }
    if nome.starts_with('#') {
        return Err("nome não pode iniciar com '#'".into());
    }
    if !host_valido(&d.ip) {
        return Err("host inválido".into());
    }
    for c in &[&d.user, &d.pass] {
        if tem_controle_ou_sep(c) {
            return Err("credencial contém caractere inválido".into());
        }
    }
    if !(1..=65535).contains(&d.port) {
        return Err("porta fora de 1..=65535".into());
    }
    if !TIPOS.contains(&d.typ.as_str()) {
        return Err("tipo inválido".into());
    }
    if !MARCAS.contains(&d.brand.as_str()) {
        return Err("marca inválida".into());
    }
    if d.max == 0 || (check_max_ceiling && d.max > MAX_CANAIS) {
        return Err("canais inválidos".into());
    }
    Ok(())
}

pub fn validate(d: &Device) -> Result<(), String> {
    validate_internal(d, true)
}

pub fn validate_record(d: &Device) -> Result<(), String> {
    validate_internal(d, false)
}

pub fn serialize(ds: &[Device]) -> String {
    let mut s = String::from("# name|type|ip|user|pass|max_channels|rtsp_port|brand\n");
    for d in ds {
        s += &format!(
            "{}|{}|{}|{}|{}|{}|{}|{}\n",
            d.name, d.typ, d.ip, d.user, d.pass, d.max, d.port, d.brand
        );
    }
    s
}

pub fn parse(content: &str) -> Result<Vec<Device>, String> {
    let mut out = Vec::new();
    for (n, line) in content.lines().enumerate() {
        let linha = n + 1;
        let apar = line.trim();
        if apar.is_empty() {
            continue;
        }
        if apar.starts_with('#') {
            if is_known_header(apar) {
                continue; // cabeçalho existente
            }
            if apar.contains('|') {
                return Err(format!("linha {linha}: comentário com estrutura de registro"));
            }
            continue; // comentário comum
        }
        let p: Vec<&str> = line.split('|').collect();
        if p.len() != 6 && p.len() != 7 && p.len() != 8 {
            return Err(format!(
                "linha {linha}: esperadas 6, 7 ou 8 colunas, encontradas {}",
                p.len()
            ));
        }
        let nome = p[0].trim();
        let typ = p[1].trim().to_lowercase();
        let ip = p[2].trim();
        let user = p[3].to_string(); // preserva espaços da credencial
        let pass = p[4].to_string(); // preserva espaços da credencial
        let max: u32 = p[5].trim().parse().map_err(|_| format!("linha {linha}: canais inválidos"))?;
        let porta: u16 = match p.get(6).map(|x| x.trim()).filter(|x| !x.is_empty()) {
            None => 554,
            Some(x) => x
                .parse::<u32>()
                .map_err(|_| format!("linha {linha}: porta inválida"))
                .and_then(|v| {
                    u16::try_from(v).map_err(|_| format!("linha {linha}: porta inválida"))
                })?,
        };
        let brand: String = match p.get(7).map(|x| x.trim()).filter(|x| !x.is_empty()) {
            None => "dahua".into(),
            Some(x) => x.to_lowercase(),
        };
        let d = Device {
            name: nome.to_string(),
            typ,
            ip: ip.to_string(),
            user,
            pass,
            max,
            port: porta,
            brand,
        };
        validate_record(&d).map_err(|e| format!("linha {linha}: {e}"))?;
        out.push(d);
    }
    Ok(out)
}

#[cfg(test)]
mod t {
    use super::*;
    use crate::crypto;

    fn dev() -> Device {
        Device {
            name: "Casa".into(),
            typ: "dvr".into(),
            ip: "192.168.0.5".into(),
            user: "admin".into(),
            pass: "p@ss".into(),
            max: 16,
            port: 554,
            brand: "hikvision".into(),
        }
    }

    #[test]
    fn roundtrip_oito_campos() {
        let ds = vec![
            Device {
                name: "Câmera & Casa".into(),
                typ: "nvr".into(),
                ip: "10.0.0.9".into(),
                user: " u ".into(),
                pass: " p @ss ".into(),
                max: 32,
                port: 8080,
                brand: "intelbras".into(),
            },
            Device {
                name: "Galpão Sul".into(),
                typ: "cam".into(),
                ip: "cam-sul.local".into(),
                user: "operador".into(),
                pass: "a b c".into(),
                max: 1,
                port: 8554,
                brand: "hikvision".into(),
            },
            Device {
                name: "Portaria".into(),
                typ: "dvr".into(),
                ip: "192.168.10.20".into(),
                user: "viewer".into(),
                pass: "".into(),
                max: 256,
                port: 554,
                brand: "dahua".into(),
            },
        ];
        let texto = serialize(&ds);
        let lido = parse(&texto).unwrap();
        assert_eq!(lido, ds);

        // CRLF
        let crlf = format!("{}\r\n", texto.replace('\n', "\r\n"));
        let lido = parse(&crlf).unwrap();
        assert_eq!(lido, ds);

        // lista vazia cifrada (após excluir o último)
        let vazio = serialize(&[]);
        let lido = parse(&vazio).unwrap();
        assert!(lido.is_empty());
    }

    #[test]
    fn roundtrip_cripto_com_e_sem_prefixo() {
        let ds = vec![
            dev(),
            Device {
                name: "Filial São Paulo".into(),
                typ: "nvr".into(),
                ip: "dvr.filial.lan".into(),
                user: "adm ".into(),
                pass: " s3nha ".into(),
                max: 64,
                port: 1554,
                brand: "intelbras".into(),
            },
        ];
        let texto = serialize(&ds);
        for pref in ["", "BKP:"] {
            let c = crypto::encrypt(&texto, "senha").unwrap();
            let texto2 = crypto::decrypt(&format!("{pref}{c}"), "senha").unwrap();
            assert_eq!(parse(&texto2).unwrap(), ds);
        }
    }

    #[test]
    fn legados_seis_e_sete_colunas() {
        let seis = "Casa|dvr|192.168.0.5|admin|p@ss|16\n";
        let sete = "Casa|dvr|192.168.0.5|admin|p@ss|16|1554\n";
        let lido6 = parse(seis).unwrap();
        assert_eq!(lido6[0].port, 554);
        assert_eq!(lido6[0].brand, "dahua");
        let lido7 = parse(sete).unwrap();
        assert_eq!(lido7[0].port, 1554);
        assert_eq!(lido7[0].brand, "dahua");
    }

    #[test]
    fn legado_acima_do_teto_abre_e_preserva_sem_truncar() {
        let texto = "DVR Antigo|dvr|192.168.0.5|admin|p@ss|512|554|dahua\n";
        let lido = parse(texto).unwrap();
        assert_eq!(lido[0].max, 512);
        assert!(serialize(&lido).contains("|512|554|dahua"));
        assert!(validate(&lido[0]).is_err());
    }

    #[test]
    fn cabecalho_vazio_comentarios_sao_aceitos() {
        let texto = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\n\n# comentário comum\n";
        assert!(parse(texto).unwrap().is_empty());
    }

    #[test]
    fn nome_iniciado_em_hash_e_rejeitado() {
        for nome in ["#Casa", "  #Casa"] {
            let d = Device {
                name: nome.into(),
                ..dev()
            };
            assert!(validate(&d).is_err());
            let texto = serialize(&[d]);
            assert!(parse(&texto).is_err());
        }
    }

    #[test]
    fn comentario_com_estrutura_de_registro_e_acusado_com_linha() {
        let texto = "A|dvr|1.2.3.4|admin|x|8|554|dahua\n# Casa|dvr|1.2.3.4|admin|x|16|554|dahua\nB|dvr|1.2.3.5|admin|x|8|554|dahua\n";
        let err = parse(texto).unwrap_err();
        assert!(err.contains("linha 2"), "erro obtido: {err}");
    }

    #[test]
    fn cabecalho_falso_como_registro_comentado_e_rejeitado() {
        let texto = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\n# name|dvr|a.local|u|x|1|554|dahua\n";
        let err = parse(texto).unwrap_err();
        assert!(err.contains("linha 2"), "erro obtido: {err}");
    }

    #[test]
    fn nome_com_espacos_externos_rejeitado_em_validate() {
        let d = Device {
            name: " Casa ".into(),
            ..dev()
        };
        assert!(validate(&d).is_err());
    }

    #[test]
    fn campos_opcionais_vazios_recebem_padrao() {
        let l7 = parse("Casa|dvr|1.2.3.4|admin|p@ss|16|\n").unwrap();
        assert_eq!(l7[0].port, 554);
        assert_eq!(l7[0].brand, "dahua");

        let l8 = parse("Casa|dvr|1.2.3.4|admin|p@ss|16||\n").unwrap();
        assert_eq!(l8[0].port, 554);
        assert_eq!(l8[0].brand, "dahua");

        let l8_port = parse("Casa|dvr|1.2.3.4|admin|p@ss|16|1554|\n").unwrap();
        assert_eq!(l8_port[0].port, 1554);
        assert_eq!(l8_port[0].brand, "dahua");
    }

    #[test]
    fn colunas_inexistentes_extras_e_curta_rejeitadas_com_linha() {
        let e1 = parse("A|dvr|1.2.3.4|admin|p@ss|16|554|dahua\nCasa|dvr|1.2.3.4|admin|p@ss|16|554|dahua|extra\n").unwrap_err();
        assert!(e1.contains("linha 2"), "erro obtido: {e1}");
        let e2 = parse("Casa|dvr|1.2.3.4|admin|p@ss\n").unwrap_err();
        assert!(e2.contains("linha 1"), "erro obtido: {e2}");
        let e3 = parse("Casa|dvr|1.2.3.4|admin|p@ss|16|0|dahua\n").unwrap_err();
        assert!(e3.contains("linha 1"), "erro obtido: {e3}");
        let e4 = parse("Casa|dvr|1.2.3.4|admin|p@ss|abc|554|dahua\n").unwrap_err();
        assert!(e4.contains("linha 1"), "erro obtido: {e4}");
        let e5 = parse("Casa|dvr|1.2.3.4|admin|p@ss|16|554|outra\n").unwrap_err();
        assert!(e5.contains("linha 1"), "erro obtido: {e5}");
    }

    #[test]
    fn separadores_e_campos_invalidos_rejeitados() {
        for sep in ["|", "\r", "\n", "\0"] {
            let mut d = dev();
            d.name = format!("Casa{sep}x");
            assert!(validate(&d).is_err(), "name com {sep:?}");
            let mut d = dev();
            d.ip = format!("host{sep}x");
            assert!(validate(&d).is_err(), "ip com {sep:?}");
            let mut d = dev();
            d.user = format!("adm{sep}x");
            assert!(validate(&d).is_err(), "user com {sep:?}");
            let mut d = dev();
            d.pass = format!("pw{sep}x");
            assert!(validate(&d).is_err(), "pass com {sep:?}");
        }
        for host_ruim in ["", "host|x", "192.168.", "999.999.999.999", "a b", "host/x", "u@host", "host:554", "-bad.lan"] {
            let mut d = dev();
            d.ip = host_ruim.into();
            assert!(validate(&d).is_err(), "host inválido aceito: {host_ruim}");
        }
        for host_bom in ["192.168.0.5", "localhost", "dvr-1.empresa.local", "[::1]"] {
            let mut d = dev();
            d.ip = host_bom.into();
            assert!(validate(&d).is_ok(), "host válido rejeitado: {host_bom}");
        }
        let mut d = dev();
        d.port = 0;
        assert!(validate(&d).is_err());
        let mut d = dev();
        d.typ = "tv".into();
        assert!(validate(&d).is_err());
        let mut d = dev();
        d.brand = "sony".into();
        assert!(validate(&d).is_err());
        let mut d = dev();
        d.max = 0;
        assert!(validate(&d).is_err());
        let mut d = dev();
        d.max = 257;
        assert!(validate(&d).is_err());
        let mut d = dev();
        d.max = 256;
        assert!(validate(&d).is_ok());
        let mut d = dev();
        d.name = "  ".into();
        assert!(validate(&d).is_err());
    }
}
