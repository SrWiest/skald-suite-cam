mod crypto;
mod model;
mod onvif;
mod player;
mod rtsp;

use model::Device;
use slint::{Model, ModelRc, VecModel, Weak};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::Write,
    net::{TcpStream, ToSocketAddrs},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
        mpsc, Arc, Mutex,
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

slint::include_modules!();

#[derive(Default)]
struct S {
    devices: Vec<Device>,
    pw: String,
    conf: PathBuf,
    status: HashMap<String, (String, i32)>,
    editing: Option<usize>,
    chans: Vec<(usize, u32)>, // mosaico: (índice do dispositivo, canal)
    msel: Vec<bool>,
    wall_stop: Arc<AtomicBool>,
    wall_threads: Vec<JoinHandle<()>>,
    diag_stop: Arc<AtomicBool>,
    ptz: Option<Arc<onvif::Ptz>>,
    ptz_gen: u64,
    ptz_move_stop: Option<Arc<AtomicBool>>,
    prompt: String,
    import_path: Option<PathBuf>,
    pending_import: Option<Vec<Device>>,
    pending_delete: Option<(usize, Device)>,
    thumbs: HashMap<String, PathBuf>,
    thumbs_dir: Option<PathBuf>,
    rev: u64,
    player_dev: String,
    blocked: bool,
    legacy_unencrypted: bool,
    monitor_started: bool,
    need_thumbs: bool,
    _lock: Option<File>,
}
type Sh = Arc<Mutex<S>>;
static FAILS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
static LOCK_UNTIL: AtomicU64 = AtomicU64::new(0); // bloqueio: 30s × (falhas-4) a partir da 5ª
fn now_s() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0) }

enum PtzQueueItem {
    Cmd(
        Arc<onvif::Ptz>,
        Option<(f64, f64, f64)>,
        Option<Arc<AtomicBool>>,
        Box<dyn Fn(String) + Send>,
    ),
    Flush(mpsc::SyncSender<()>),
}

fn ptz_queue_tx() -> &'static Mutex<mpsc::Sender<PtzQueueItem>> {
    static TX: std::sync::OnceLock<Mutex<mpsc::Sender<PtzQueueItem>>> = std::sync::OnceLock::new();
    TX.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<PtzQueueItem>();
        std::thread::spawn(move || {
            for item in rx {
                match item {
                    PtzQueueItem::Cmd(target, cmd, cancel_flag, on_err) => match cmd {
                        Some((x, y, z)) => {
                            if cancel_flag.as_ref().is_some_and(|f| f.load(SeqCst)) {
                                continue;
                            }
                            if let Err(e) = target.mv(x, y, z) {
                                on_err(e);
                            }
                        }
                        None => {
                            let mut last_err = None;
                            for attempt in 0..3 {
                                match target.stop() {
                                    Ok(()) => {
                                        last_err = None;
                                        break;
                                    }
                                    Err(e) => {
                                        last_err = Some(e);
                                        if attempt < 2 {
                                            std::thread::sleep(Duration::from_millis(80));
                                        }
                                    }
                                }
                            }
                            if let Some(e) = last_err {
                                on_err(format!("Falha ao parar PTZ: {e}"));
                            }
                        }
                    },
                    PtzQueueItem::Flush(done) => {
                        let _ = done.send(());
                    }
                }
            }
        });
        Mutex::new(tx)
    })
}

// Uma única thread serializa mover/parar: o "parar" nunca ultrapassa o "mover" e usa o mesmo destino.
fn ptz_send_with_flag(
    target: Arc<onvif::Ptz>,
    cmd: Option<(f64, f64, f64)>,
    cancel_flag: Option<Arc<AtomicBool>>,
    on_err: impl Fn(String) + Send + 'static,
) {
    let _ = ptz_queue_tx()
        .lock()
        .unwrap()
        .send(PtzQueueItem::Cmd(target, cmd, cancel_flag, Box::new(on_err)));
}

fn ptz_send(target: Arc<onvif::Ptz>, cmd: Option<(f64, f64, f64)>, w: Weak<MainWindow>) {
    ptz_send_with_flag(target, cmd, None, move |msg| toast(&w, msg));
}

fn ptz_flush() {
    let (tx, rx) = mpsc::sync_channel(1);
    if ptz_queue_tx().lock().unwrap().send(PtzQueueItem::Flush(tx)).is_ok() {
        let _ = rx.recv_timeout(Duration::from_secs(10));
    }
}

fn cancel_ptz_move(s: &mut S) {
    if let Some(flag) = s.ptz_move_stop.take() {
        flag.store(true, SeqCst);
    }
}

fn enqueue_ptz_stop(s: &mut S, w: &Weak<MainWindow>) {
    cancel_ptz_move(s);
    if let Some(target) = s.ptz.clone() {
        ptz_send(target, None, w.clone());
    }
}

fn enqueue_ptz_move_if_active_with(
    sh: &Sh,
    target: &Arc<onvif::Ptz>,
    ptz_epoch: u64,
    move_stop: &Arc<AtomicBool>,
    cmd: (f64, f64, f64),
    on_err: impl Fn(String) + Send + 'static,
) -> bool {
    let s = sh.lock().unwrap();
    if move_stop.load(SeqCst) || s.ptz_gen != ptz_epoch {
        return false;
    }
    ptz_send_with_flag(target.clone(), Some(cmd), Some(move_stop.clone()), on_err);
    true
}

fn enqueue_ptz_move_if_active(
    sh: &Sh,
    target: &Arc<onvif::Ptz>,
    ptz_epoch: u64,
    move_stop: &Arc<AtomicBool>,
    cmd: (f64, f64, f64),
    w: &Weak<MainWindow>,
) -> bool {
    let w = w.clone();
    enqueue_ptz_move_if_active_with(sh, target, ptz_epoch, move_stop, cmd, move |msg| toast(&w, msg))
}

fn stop_and_invalidate_ptz(s: &mut S, w: &Weak<MainWindow>) {
    cancel_ptz_move(s);
    if let Some(target) = s.ptz.take() {
        ptz_send(target, None, w.clone());
    }
    s.ptz_gen = s.ptz_gen.wrapping_add(1);
}

static TOAST_GEN: AtomicU64 = AtomicU64::new(0);

fn toast(w: &Weak<MainWindow>, msg: impl Into<String>) {
    let msg = msg.into();
    let gid = TOAST_GEN.fetch_add(1, SeqCst) + 1;
    let _ = w.upgrade_in_event_loop(move |ui| { ui.set_toast(msg.into()); ui.set_toast_on(true); });
    let w = w.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(3));
        if TOAST_GEN.load(SeqCst) == gid { let _ = w.upgrade_in_event_loop(|ui| ui.set_toast_on(false)); }
    });
}

fn channels(d: &Device) -> u32 { if d.typ == "cam" { 1 } else { d.max.max(1) } }

pub(crate) fn confirmed_profile(_d: &Device, _ch: u32) -> Option<String> {
    // O formato atual de cadastro não guarda o mapeamento confirmado canal -> perfil ONVIF.
    None
}

fn check_names(ds: &[Device]) -> Result<(), String> {
    let mut seen_lit: HashMap<String, usize> = HashMap::new();
    let mut seen_path: HashMap<PathBuf, usize> = HashMap::new();
    let base = Path::new(".");
    for (idx, d) in ds.iter().enumerate() {
        let item = idx + 1;
        let lit = d.name.trim().to_string();
        if let Some(&prev) = seen_lit.get(&lit) {
            return Err(format!("itens {prev} e {item}: nome duplicado"));
        }
        seen_lit.insert(lit, item);
        let tp = rtsp::titles_path(base, d);
        if let Some(&prev) = seen_path.get(&tp) {
            return Err(format!("itens {prev} e {item}: conflito de arquivo de títulos"));
        }
        seen_path.insert(tp, item);
    }
    Ok(())
}

pub(crate) fn conflict_indices(ds: &[Device]) -> std::collections::BTreeSet<usize> {
    let mut by_lit: HashMap<String, Vec<usize>> = HashMap::new();
    let mut by_path: HashMap<PathBuf, Vec<usize>> = HashMap::new();
    let base = Path::new(".");
    for (i, d) in ds.iter().enumerate() {
        by_lit.entry(d.name.trim().to_string()).or_default().push(i);
        by_path.entry(rtsp::titles_path(base, d)).or_default().push(i);
    }
    let mut out = std::collections::BTreeSet::new();
    for idxs in by_lit.values().chain(by_path.values()) {
        if idxs.len() > 1 {
            out.extend(idxs.iter().copied());
        }
    }
    out
}

pub(crate) fn has_conflicts(ds: &[Device]) -> bool {
    !conflict_indices(ds).is_empty()
}

pub(crate) fn conflict_summary(ds: &[Device]) -> Option<String> {
    let idxs = conflict_indices(ds);
    if idxs.is_empty() {
        return None;
    }
    let list: Vec<String> = idxs.iter().map(|i| (i + 1).to_string()).collect();
    Some(format!("itens {}: conflito de nome ou arquivo de títulos", list.join(", ")))
}

fn ensure_device_usable(s: &S, idx: usize) -> Result<(), String> {
    if conflict_indices(&s.devices).contains(&idx) {
        let msg = conflict_summary(&s.devices).unwrap_or_default();
        return Err(format!("Resolva o conflito antes de abrir ({msg})"));
    }
    Ok(())
}

fn write_exclusive_file(dir: &Path, prefix: &str, suffix: &str, data: &[u8]) -> Result<PathBuf, String> {
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;
    for _ in 0..32 {
        let p = dir.join(format!("{prefix}{:016x}{suffix}", rand::random::<u64>()));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        match opts.open(&p) {
            Ok(mut f) => {
                if let Err(e) = f.write_all(data).and_then(|_| f.sync_all()) {
                    let _ = std::fs::remove_file(&p);
                    return Err(e.to_string());
                }
                return Ok(p);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("falha ao criar arquivo temporário exclusivo".into())
}

pub(crate) fn lock_conf(conf: &Path) -> Result<File, String> {
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;
    let p = conf.join("devices.lock");
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let f = opts.open(&p).map_err(|e| format!("erro ao abrir trava do cadastro: {e}"))?;
    f.try_lock().map_err(|e| match e {
        std::fs::TryLockError::WouldBlock => "outra instância já está usando este cadastro".to_string(),
        std::fs::TryLockError::Error(err) => format!("erro ao travar cadastro: {err}"),
    })?;
    Ok(f)
}

fn ensure_not_dangling_or_dir(p: &Path, label: &str) -> Result<bool, String> {
    match std::fs::symlink_metadata(p) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!("erro ao acessar {label}: {e}")),
        Ok(m) => {
            if m.file_type().is_symlink() && std::fs::metadata(p).is_err() {
                return Err(format!("{label}: link simbólico pendente ou inválido"));
            }
            let target_meta = std::fs::metadata(p).map_err(|e| format!("erro ao acessar {label}: {e}"))?;
            if target_meta.is_dir() {
                return Err(format!("{label} é um diretório"));
            }
            Ok(true)
        }
    }
}

fn copy_exclusive_no_replace(src: &Path, dst: &Path, dir: &Path) -> Result<(), String> {
    let bytes = std::fs::read(src).map_err(|e| format!("erro ao ler origem da migração: {e}"))?;
    let tmp = write_exclusive_file(dir, ".mig-", ".tmp", &bytes)?;
    match std::fs::hard_link(&tmp, dst) {
        Ok(()) => {
            let _ = std::fs::remove_file(&tmp);
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = std::fs::remove_file(&tmp);
            Ok(())
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            Err(format!("erro ao concluir migração: {e}"))
        }
    }
}

pub(crate) fn migrate_from(conf: &Path, legacy_src: &Path, cache_old: Option<&Path>) -> Result<(), String> {
    let dst = conf.join("devices.conf");
    if !ensure_not_dangling_or_dir(&dst, "devices.conf")?
        && ensure_not_dangling_or_dir(legacy_src, "cadastro legado")?
    {
        copy_exclusive_no_replace(legacy_src, &dst, conf)?;
    }
    let Some(old) = cache_old else { return Ok(()) };
    match std::fs::read_dir(old) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Ok(()),
        Ok(entries) => {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().is_some_and(|x| x == "titles") {
                    let t = conf.join(e.file_name());
                    if !ensure_not_dangling_or_dir(&t, "arquivo de títulos")? {
                        let _ = copy_exclusive_no_replace(&p, &t, conf);
                    }
                }
            }
            Ok(())
        }
    }
}

// Migra devices.conf antigo (pasta atual) e .titles (~/.cache/cameras), sem sobrescrever.
pub(crate) fn migrate(conf: &Path) -> Result<(), String> {
    let old = dirs::cache_dir().map(|c| c.join("cameras"));
    migrate_from(conf, Path::new("devices.conf"), old.as_deref())
}

pub(crate) fn read_conf(conf: &Path) -> Result<Option<String>, String> {
    let p = conf.join("devices.conf");
    if !ensure_not_dangling_or_dir(&p, "devices.conf")? {
        return Ok(None);
    }
    let bytes = std::fs::read(&p).map_err(|e| format!("erro ao ler devices.conf: {e}"))?;
    let text = String::from_utf8(bytes).map_err(|_| "devices.conf contém UTF-8 inválido".to_string())?;
    if text.trim().is_empty() {
        return Err("devices.conf existe, mas está em branco".into());
    }
    Ok(Some(text))
}

fn save_write_raw(conf: &Path, ds: &[Device], pw: &str) -> Result<(), String> {
    for (idx, d) in ds.iter().enumerate() {
        model::validate_record(d).map_err(|e| format!("item {}: {e}", idx + 1))?;
    }
    let enc = crypto::encrypt(&model::serialize(ds), pw)?;
    let p = conf.join("devices.conf");
    let tmp = write_exclusive_file(conf, "devices.conf.", ".tmp", enc.as_bytes())?;
    if let Err(e) = std::fs::rename(&tmp, &p) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.to_string());
    }
    Ok(())
}

pub(crate) fn save(conf: &Path, ds: &[Device], pw: &str) -> Result<(), String> {
    check_names(ds)?;
    save_write_raw(conf, ds, pw)
}

fn save_backup_copy(s: &S) -> Result<PathBuf, String> {
    let raw = read_conf(&s.conf)?.ok_or("Cadastro atual ausente")?;
    let copia = if s.legacy_unencrypted {
        if model::parse(&raw)? != s.devices {
            return Err("O cadastro mudou desde a abertura".into());
        }
        crypto::encrypt(&raw, &s.pw)?
    } else {
        if model::parse(&crypto::decrypt(&raw, &s.pw)?)? != s.devices {
            return Err("O cadastro mudou desde a abertura".into());
        }
        raw
    };
    write_exclusive_file(&s.conf, "devices.conf.before-import-", ".bak", copia.as_bytes())
}

pub(crate) fn is_protected_conf_path(conf: &Path, dest: &Path) -> bool {
    let protected = [conf.join("devices.conf"), conf.join("devices.lock")];
    let dest_parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let dest_parent_canon = std::fs::canonicalize(dest_parent).ok();
    let conf_canon = std::fs::canonicalize(conf).ok();
    let dest_canon = std::fs::canonicalize(dest).ok();

    for prot in &protected {
        if dest == prot {
            return true;
        }
        if let (Some(dc), Some(pc)) = (&dest_canon, std::fs::canonicalize(prot).ok())
            && dc == &pc
        {
            return true;
        }
        if let (Some(dpc), Some(cc), Some(dfn), Some(pfn)) =
            (&dest_parent_canon, &conf_canon, dest.file_name(), prot.file_name())
            && dpc == cc
            && dfn == pfn
        {
            return true;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if let (Ok(dm), Ok(pm)) = (std::fs::metadata(dest), std::fs::metadata(prot))
                && dm.dev() == pm.dev()
                && dm.ino() == pm.ino()
            {
                return true;
            }
        }
    }
    false
}

pub(crate) fn export_backup(conf: &Path, ds: &[Device], pw: &str, dest: &Path) -> Result<(), String> {
    if is_protected_conf_path(conf, dest) {
        return Err("não é permitido sobrescrever o cadastro principal na exportação".into());
    }
    if std::fs::symlink_metadata(dest).is_ok_and(|m| m.is_dir()) {
        return Err("destino é um diretório".into());
    }
    let enc = crypto::encrypt(&model::serialize(ds), pw)?;
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let tmp = write_exclusive_file(parent, ".backup-", ".tmp", format!("BKP:{enc}").as_bytes())?;
    if let Err(e) = std::fs::rename(&tmp, dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.to_string());
    }
    Ok(())
}

fn is_shown(d: &Device, filter: &str) -> bool {
    let f = filter.to_lowercase();
    f.is_empty() || d.name.to_lowercase().contains(&f) || d.ip.contains(&f)
}

fn rebuild(ui: &MainWindow, s: &S) {
    let f = ui.get_filter().to_string();
    let conflicts = conflict_indices(&s.devices);
    let rows: Vec<DeviceRow> = s.devices.iter().enumerate().map(|(i, d)| {
        let (st, lv) = if conflicts.contains(&i) {
            ("CONFLITO".into(), 0)
        } else {
            s.status.get(&d.name).cloned().unwrap_or(("…".into(), 3))
        };
        let shown = is_shown(d, &f);
        DeviceRow {
            name: d.name.clone().into(),
            typ: d.typ.to_uppercase().into(),
            ip: d.ip.clone().into(),
            brand: d.brand.clone().into(),
            status: st.into(),
            level: lv,
            thumb: s.thumbs.get(&d.name).and_then(|p| slint::Image::load_from_path(p).ok()).unwrap_or_default(),
            has_thumb: s.thumbs.contains_key(&d.name),
            shown,
        }
    }).collect();
    if let Ok(sel) = usize::try_from(ui.get_sel())
        && !rows.get(sel).is_some_and(|r| r.shown)
    {
        ui.set_sel(-1);
    }
    ui.set_devices(ModelRc::new(VecModel::from(rows)));
}

fn view_rows(s: &S, d: &Device) -> Vec<ChRow> {
    let t = rtsp::load_titles(&s.conf, d);
    (1..=channels(d)).map(|n| ChRow {
        label: match t.get(&n) { Some(x) => format!("Canal {n} — {x}"), None => format!("Canal {n}") }.into(),
        on: false,
        ptz: confirmed_profile(d, n).is_some(),
    }).collect()
}

// Sonda canais em lotes paralelos; `on(canal, online)` é chamado após cada lote se não cancelado.
fn probe_all(d: &Device, main: bool, stop: &AtomicBool, mut on: impl FnMut(u32, bool)) {
    let chs: Vec<u32> = (1..=channels(d)).collect();
    for chunk in chs.chunks(8) {
        if stop.load(SeqCst) { return; }
        let res: Vec<(u32, bool)> = std::thread::scope(|sc| {
            let hs: Vec<_> = chunk.iter().map(|&c| sc.spawn(move || (c, rtsp::probe(&rtsp::live_url(d, c, main), 3)))).collect();
            hs.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        if stop.load(SeqCst) { return; }
        for (c, ok) in res {
            if stop.load(SeqCst) { return; }
            on(c, ok);
        }
    }
}

fn reachable(d: &Device) -> bool {
    format!("{}:{}", d.ip, d.port).to_socket_addrs().ok()
        .and_then(|mut a| a.next())
        .map(|a| TcpStream::connect_timeout(&a, Duration::from_secs(2)).is_ok()).unwrap_or(false)
}

fn capture_thumbs_with(
    sh: &Sh,
    dir: PathBuf,
    reach_fn: impl Fn(&Device) -> bool,
    snap_fn: impl Fn(&Device, &Path) -> bool,
    mut on_thumb: impl FnMut() -> bool,
) {
    let (devs, rev) = {
        let mut s = sh.lock().unwrap();
        s.need_thumbs = false;
        if let Some(old) = s.thumbs_dir.replace(dir.clone()) {
            let _ = std::fs::remove_dir_all(old);
        }
        (s.devices.clone(), s.rev)
    };
    if has_conflicts(&devs) {
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    for (i, d) in devs.iter().enumerate() {
        if sh.lock().unwrap().rev != rev {
            return;
        }
        if !reach_fn(d) {
            continue;
        }
        let p = dir.join(format!("{i}-{rev}.jpg"));
        if !snap_fn(d, &p) {
            continue;
        }
        {
            let mut s = sh.lock().unwrap();
            if s.rev != rev {
                let _ = std::fs::remove_file(&p);
                return;
            }
            s.thumbs.insert(d.name.clone(), p);
        }
        if !on_thumb() {
            return;
        }
    }
}

fn start_thumbs(w: Weak<MainWindow>, sh: Sh) {
    std::thread::spawn(move || {
        let Ok(dir) = rtsp::private_dir() else { return };
        let sh2 = sh.clone();
        capture_thumbs_with(
            &sh,
            dir,
            reachable,
            |d, p| rtsp::snapshot(&rtsp::live_url(d, 1, false), p),
            move || {
                let st = sh2.clone();
                w.upgrade_in_event_loop(move |ui| rebuild(&ui, &st.lock().unwrap())).is_ok()
            },
        );
    });
}

fn start_monitor(w: Weak<MainWindow>, sh: Sh) {
    std::thread::spawn(move || loop {
        let (devs, rev) = {
            let s = sh.lock().unwrap();
            (s.devices.clone(), s.rev)
        };
        if !has_conflicts(&devs) {
            for d in &devs {
                if sh.lock().unwrap().rev != rev { break; }
                let r = if channels(d) > model::MAX_CANAIS {
                    ("LIMITE >256".to_string(), 1)
                } else if !reachable(d) {
                    ("OFFLINE".to_string(), 0)
                } else if d.typ == "cam" {
                    ("1 / 1".to_string(), 2)
                } else {
                    let mut n = 0;
                    let stop = AtomicBool::new(false);
                    probe_all(d, false, &stop, |_, ok| if ok { n += 1 });
                    (format!("{n} / {}", d.max), if n == d.max { 2 } else { 1 })
                };
                let was = {
                    let mut s = sh.lock().unwrap();
                    if s.rev != rev { break; }
                    s.status.insert(d.name.clone(), r.clone())
                };
                if r.0 == "OFFLINE" && was.is_some_and(|(s, _)| s != "OFFLINE") {
                    let m = format!("{} ficou OFFLINE", d.name);
                    toast(&w, m.clone());
                    let _ = std::process::Command::new("notify-send").args(["-a", "SKALD SUITE CAM", "-u", "critical", "Câmera offline", &m]).spawn();
                }
                let st = sh.clone();
                if w.upgrade_in_event_loop(move |ui| rebuild(&ui, &st.lock().unwrap())).is_err() { return; }
            }
        }
        std::thread::sleep(Duration::from_secs(15));
    });
}

fn ensure_workers_running(w: &Weak<MainWindow>, sh: &Sh) {
    let (start_mon, start_th) = {
        let mut s = sh.lock().unwrap();
        if has_conflicts(&s.devices) {
            return;
        }
        let mon = !s.monitor_started;
        if mon {
            s.monitor_started = true;
        }
        let th = s.need_thumbs;
        if th {
            s.need_thumbs = false;
        }
        (mon, th)
    };
    if start_mon {
        start_monitor(w.clone(), sh.clone());
    }
    if start_th {
        start_thumbs(w.clone(), sh.clone());
    }
}

fn grid(n: usize) -> (usize, usize) { let c = (n as f64).sqrt().ceil().max(1.0) as usize; (c, n.div_ceil(c)) }

fn dev_at(s: &S, i: i32) -> Option<Device> { usize::try_from(i).ok().and_then(|i| s.devices.get(i).cloned()) }

enum ConfKind {
    Absent,
    Legacy(Vec<Device>),
    Encrypted(String),
}

fn classify_conf(raw: Option<String>) -> Result<ConfKind, String> {
    let Some(txt) = raw else { return Ok(ConfKind::Absent); };
    let looks_legacy = txt
        .lines()
        .any(|l| model::is_known_header(l) || l.trim_start().starts_with("# name|"));
    if looks_legacy {
        let devs = model::parse(&txt)?;
        Ok(ConfKind::Legacy(devs))
    } else {
        Ok(ConfKind::Encrypted(txt))
    }
}

fn complete_login(s: &mut S, ck: &ConfKind, a: &str, b: &str) -> Result<Option<String>, String> {
    let (devices, legacy_kept) = match ck {
        ConfKind::Absent => {
            if a.chars().count() < 4 {
                return Err("Mínimo 4 caracteres".into());
            }
            if a != b {
                return Err("As senhas não conferem".into());
            }
            save(&s.conf, &[], a).map_err(|e| format!("Erro ao salvar: {e}"))?;
            (Vec::new(), false)
        }
        ConfKind::Legacy(devs) => {
            if a.chars().count() < 4 {
                return Err("Mínimo 4 caracteres".into());
            }
            if a != b {
                return Err("As senhas não conferem".into());
            }
            if has_conflicts(devs) {
                (devs.clone(), true)
            } else {
                save(&s.conf, devs, a).map_err(|e| format!("Erro ao salvar: {e}"))?;
                (devs.clone(), false)
            }
        }
        ConfKind::Encrypted(raw) => {
            let wait = LOCK_UNTIL.load(SeqCst).saturating_sub(now_s());
            if wait > 0 {
                return Err(format!("Muitas tentativas. Aguarde {wait}s"));
            }
            match crypto::decrypt(raw.trim(), a) {
                Ok(t) => {
                    FAILS.store(0, SeqCst);
                    let devs = model::parse(&t).map_err(|e| format!("Erro no cadastro: {e}"))?;
                    (devs, false)
                }
                Err(_) => {
                    let n = FAILS.fetch_add(1, SeqCst) + 1;
                    if n >= 5 {
                        LOCK_UNTIL.store(now_s() + 30 * (n as u64 - 4), SeqCst);
                    }
                    return Err("Senha incorreta".into());
                }
            }
        }
    };
    let conflict_msg = conflict_summary(&devices);
    s.devices = devices;
    s.pw = a.to_string();
    s.legacy_unencrypted = legacy_kept;
    s.need_thumbs = conflict_msg.is_none();
    Ok(conflict_msg)
}

fn apply_save_form(s: &mut S, d: Device) -> Result<(), String> {
    model::validate(&d)?;
    let mut cand = s.devices.clone();
    let target_idx = match s.editing {
        Some(i) if i < cand.len() => {
            cand[i] = d;
            Some(i)
        }
        _ => {
            cand.push(d);
            None
        }
    };
    let old_c = conflict_indices(&s.devices);
    if old_c.is_empty() {
        check_names(&cand)?;
        save(&s.conf, &cand, &s.pw)?;
    } else {
        let Some(idx) = target_idx else {
            return Err("Resolva os conflitos existentes antes de adicionar novo dispositivo".into());
        };
        let new_c = conflict_indices(&cand);
        if new_c.contains(&idx) {
            return Err("Este nome ou arquivo de títulos ainda conflita com outro dispositivo".into());
        }
        if new_c.len() >= old_c.len() {
            return Err("A edição não reduziu os conflitos existentes".into());
        }
        if s.legacy_unencrypted {
            let _ = save_backup_copy(s)?;
        }
        if new_c.is_empty() {
            save(&s.conf, &cand, &s.pw)?;
        } else {
            save_write_raw(&s.conf, &cand, &s.pw)?;
        }
        s.legacy_unencrypted = false;
    }
    s.devices = cand;
    s.editing = None;
    s.rev = s.rev.wrapping_add(1);
    s.status.clear();
    s.thumbs.clear();
    s.need_thumbs = !has_conflicts(&s.devices);
    Ok(())
}

fn request_delete_target(s: &mut S, sel: i32, filter: &str) -> Result<(usize, Device), &'static str> {
    let idx = usize::try_from(sel).map_err(|_| "Nenhum dispositivo selecionado")?;
    let d = s.devices.get(idx).cloned().ok_or("Nenhum dispositivo selecionado")?;
    if !is_shown(&d, filter) {
        return Err("Nenhum dispositivo visível selecionado");
    }
    s.pending_delete = Some((idx, d.clone()));
    Ok((idx, d))
}

fn confirm_delete(s: &mut S, filter: &str) -> Result<Device, String> {
    let Some((idx, target)) = s.pending_delete.clone() else {
        return Err("nenhuma exclusão pendente".into());
    };
    if s.devices.get(idx) != Some(&target) || !is_shown(&target, filter) {
        s.pending_delete = None;
        return Err("Seleção mudou antes da confirmação; exclusão cancelada".into());
    }
    let mut cand = s.devices.clone();
    cand.remove(idx);
    let old_c = conflict_indices(&s.devices);
    if old_c.is_empty() {
        check_names(&cand)?;
        save(&s.conf, &cand, &s.pw)?;
    } else if !old_c.contains(&idx) && has_conflicts(&cand) {
        return Err("Resolva ou exclua primeiro um dispositivo em conflito".into());
    } else {
        if s.legacy_unencrypted {
            let _ = save_backup_copy(s)?;
        }
        if !has_conflicts(&cand) {
            save(&s.conf, &cand, &s.pw)?;
        } else {
            save_write_raw(&s.conf, &cand, &s.pw)?;
        }
        s.legacy_unencrypted = false;
    }
    s.devices = cand;
    s.pending_delete = None;
    s.rev = s.rev.wrapping_add(1);
    s.status.remove(&target.name);
    s.thumbs.clear();
    s.need_thumbs = !has_conflicts(&s.devices);
    Ok(target)
}

fn apply_new_pass(s: &mut S, a: &str, b: &str) -> Result<(), String> {
    if a.chars().count() < 4 {
        return Err("Mínimo 4 caracteres".into());
    }
    if a != b {
        return Err("As senhas não conferem".into());
    }
    if has_conflicts(&s.devices) {
        return Err("Resolva os conflitos antes de alterar a senha".into());
    }
    save(&s.conf, &s.devices, a).map_err(|e| format!("Erro: {e}"))?;
    s.pw = a.to_string();
    Ok(())
}

fn prepare_import_from_path(s: &mut S, p: &Path, pw: &str) -> Result<(usize, usize), String> {
    let txt = std::fs::read_to_string(p)
        .map_err(|_| "Senha do backup incorreta".to_string())
        .and_then(|t| crypto::decrypt(t.trim(), pw).map_err(|_| "Senha do backup incorreta".to_string()))?;
    let cand = model::parse(&txt).map_err(|e| format!("Backup inválido: {e}"))?;
    for (i, d) in cand.iter().enumerate() {
        model::validate(d).map_err(|e| format!("Backup inválido (item {}): {e}", i + 1))?;
    }
    if cand.is_empty() {
        return Err("Backup não contém dispositivos; lista atual mantida".into());
    }
    check_names(&cand).map_err(|e| format!("Backup com nomes conflitantes: {e}"))?;
    let cur_n = s.devices.len();
    let new_n = cand.len();
    s.pending_import = Some(cand);
    Ok((cur_n, new_n))
}

fn commit_import(s: &mut S) -> Result<PathBuf, String> {
    let Some(cand) = s.pending_import.clone() else {
        return Err("nenhuma importação pendente".into());
    };
    let bak_path = save_backup_copy(s).map_err(|e| format!("Falha ao preservar cópia atual: {e}"))?;
    save(&s.conf, &cand, &s.pw).map_err(|e| format!("Erro ao salvar importação: {e}"))?;
    s.devices = cand;
    s.pending_import = None;
    s.import_path = None;
    s.legacy_unencrypted = false;
    s.rev = s.rev.wrapping_add(1);
    s.status.clear();
    s.thumbs.clear();
    s.need_thumbs = true;
    Ok(bak_path)
}

fn diag_is_active(s: &S, stop: &Arc<AtomicBool>, modal: &str) -> bool {
    !stop.load(SeqCst) && modal == "diag" && Arc::ptr_eq(&s.diag_stop, stop)
}

fn wall_is_active(s: &S, stop: &Arc<AtomicBool>, page: &str) -> bool {
    !stop.load(SeqCst) && page == "wall" && Arc::ptr_eq(&s.wall_stop, stop)
}

fn apply_wall_tile(t: &mut WallTile, snap_ok: bool, img_path: &Path, time_str: &str) -> bool {
    if snap_ok && let Ok(img) = slint::Image::load_from_path(img_path) {
        t.img = img;
        t.has_img = true;
        t.err = false;
        t.last_ok = time_str.into();
        true
    } else {
        t.err = true;
        false
    }
}

fn main() -> Result<(), slint::PlatformError> {
    let ui = MainWindow::new()?;
    player::init(&ui);
    let conf = dirs::config_dir().unwrap_or_else(|| PathBuf::from(".")).join("monitor-cameras");

    let mut initial_err = String::new();
    let mut lock_file = None;
    let mut conf_kind = ConfKind::Absent;
    let mut blocked = false;

    if let Err(e) = std::fs::create_dir_all(&conf) {
        blocked = true;
        initial_err = format!("Erro ao criar pasta de configuração: {e}");
    } else {
        match lock_conf(&conf) {
            Err(e) => {
                blocked = true;
                initial_err = e;
            }
            Ok(f) => {
                lock_file = Some(f);
                if let Err(e) = migrate(&conf) {
                    blocked = true;
                    initial_err = e;
                } else {
                    match read_conf(&conf).and_then(classify_conf) {
                        Ok(k) => conf_kind = k,
                        Err(e) => {
                            blocked = true;
                            initial_err = format!("Cadastro bloqueado por erro: {e}");
                        }
                    }
                }
            }
        }
    }

    let first = !blocked && matches!(conf_kind, ConfKind::Absent | ConfKind::Legacy(_));
    ui.set_first_use(first);
    if !initial_err.is_empty() {
        ui.set_login_err(initial_err.into());
    }

    let sh: Sh = Arc::new(Mutex::new(S {
        conf: conf.clone(),
        blocked,
        _lock: lock_file,
        ..Default::default()
    }));

    macro_rules! cb {
        ($on:ident, |$u:ident, $st:ident, $w:ident $(, $a:ident)*| $body:block) => {{
            let $w = ui.as_weak();
            let $st = sh.clone();
            ui.$on(move |$($a),*| { let $u = $w.unwrap(); let _ = (&$st, &$w); $body });
        }};
    }

    // ---------- login ----------
    {
        let conf_kind = Arc::new(Mutex::new(Some(conf_kind)));
        cb!(on_login, |ui, sh, w, a, b| {
            {
                let s = sh.lock().unwrap();
                if s.blocked {
                    return;
                }
            }
            let (a, b) = (a.to_string(), b.to_string());
            let mut ck = conf_kind.lock().unwrap();
            let Some(kind) = ck.as_ref() else { return };
            let conflict_msg = {
                let mut s = sh.lock().unwrap();
                match complete_login(&mut s, kind, &a, &b) {
                    Ok(msg) => {
                        rebuild(&ui, &s);
                        msg
                    }
                    Err(e) => {
                        ui.set_login_err(e.into());
                        return;
                    }
                }
            };
            *ck = None;
            ui.set_lg_a("".into()); ui.set_lg_b("".into()); ui.set_login_err("".into());
            ui.set_page("main".into());
            if let Some(msg) = conflict_msg {
                toast(&w, format!("Conflito no cadastro ({msg}). Edite ou exclua para resolver."));
            } else {
                ensure_workers_running(&w, &sh);
            }
        });
    }

    // ---------- CRUD ----------
    cb!(on_open_form, |ui, sh, _w, edit| {
        let mut s = sh.lock().unwrap();
        if edit {
            let Some(d) = dev_at(&s, ui.get_sel()) else { return };
            s.editing = usize::try_from(ui.get_sel()).ok();
            ui.set_f_title("Editar dispositivo".into());
            ui.set_f_name(d.name.into()); ui.set_f_brand(d.brand.into()); ui.set_f_type(d.typ.into());
            ui.set_f_ip(d.ip.into()); ui.set_f_user(d.user.into()); ui.set_f_pass(d.pass.into());
            ui.set_f_max(d.max.to_string().into()); ui.set_f_port(d.port.to_string().into());
        } else {
            s.editing = None;
            ui.set_f_title("Novo dispositivo".into());
            ui.set_f_name("".into()); ui.set_f_brand("dahua".into()); ui.set_f_type("dvr".into());
            ui.set_f_ip("192.168.".into()); ui.set_f_user("admin".into()); ui.set_f_pass("".into());
            ui.set_f_max("32".into()); ui.set_f_port("554".into());
        }
        ui.set_modal("form".into());
    });
    cb!(on_save_form, |ui, sh, w| {
        let name = ui.get_f_name().trim().to_string();
        let typ = ui.get_f_type().trim().to_lowercase();
        let brand = ui.get_f_brand().trim().to_lowercase();
        let max = if typ == "cam" { Some(1) } else { ui.get_f_max().trim().parse::<u32>().ok() };
        let port = ui.get_f_port().trim().parse::<u16>().ok();
        let ip = ui.get_f_ip().trim().to_string();
        let (Some(max), Some(port)) = (max, port) else { toast(&w, "Canais/porta inválidos"); return };
        let d = Device { name, typ, ip, user: ui.get_f_user().to_string(), pass: ui.get_f_pass().to_string(), max, port, brand };
        {
            let mut s = sh.lock().unwrap();
            if let Err(e) = apply_save_form(&mut s, d) {
                toast(&w, if e.starts_with("Erro ao ") { e } else { format!("Erro ao salvar: {e}") });
                return;
            }
            rebuild(&ui, &s);
        }
        ui.set_modal("".into());
        toast(&w, "Dispositivo salvo");
        ensure_workers_running(&w, &sh);
    });
    cb!(on_request_delete, |ui, sh, w| {
        let mut s = sh.lock().unwrap();
        match request_delete_target(&mut s, ui.get_sel(), &ui.get_filter()) {
            Ok((_, d)) => {
                ui.set_cf_text(format!("Excluir \"{}\" ({}) da lista?", d.name, d.ip).into());
                ui.set_modal("confirm".into());
            }
            Err(msg) => {
                ui.set_sel(-1);
                toast(&w, msg);
            }
        }
    });
    cb!(on_delete_ok, |ui, sh, w| {
        {
            let mut s = sh.lock().unwrap();
            if s.pending_delete.is_none() {
                ui.set_modal("".into());
                return;
            }
            match confirm_delete(&mut s, &ui.get_filter()) {
                Ok(_) => {
                    ui.set_sel(-1);
                    rebuild(&ui, &s);
                }
                Err(e) => {
                    if s.pending_delete.is_none() {
                        ui.set_modal("".into());
                    }
                    toast(&w, e);
                    return;
                }
            }
        }
        ui.set_modal("".into());
        ensure_workers_running(&w, &sh);
    });
    cb!(on_filter_changed, |ui, sh, _w| { rebuild(&ui, &sh.lock().unwrap()); });
    cb!(on_close_modal, |ui, sh, w| {
        let mut s = sh.lock().unwrap();
        s.diag_stop.store(true, SeqCst);
        s.pending_import = None;
        s.pending_delete = None;
        stop_and_invalidate_ptz(&mut s, &w);
        ui.set_modal("".into());
    });

    // ---------- dispositivo ----------
    cb!(on_open_device, |ui, sh, w| {
        let s = sh.lock().unwrap();
        let Some(idx) = usize::try_from(ui.get_sel()).ok() else { return };
        let Some(d) = s.devices.get(idx) else { return };
        if let Err(e) = ensure_device_usable(&s, idx) {
            toast(&w, e);
            return;
        }
        if channels(d) > model::MAX_CANAIS {
            toast(&w, format!("{} excede o limite operacional de {} canais", d.name, model::MAX_CANAIS));
            return;
        }
        ui.set_v_title(format!("{} — {}", d.name, d.ip).into());
        ui.set_v_ch(ModelRc::new(VecModel::from(view_rows(&s, d))));
        ui.set_v_sel(0);
        ui.set_modal("view".into());
    });
    cb!(on_open_web, |ui, sh, _w| {
        if let Some(d) = dev_at(&sh.lock().unwrap(), ui.get_sel()) {
            let _ = std::process::Command::new("xdg-open").arg(format!("http://{}", d.ip)).spawn();
        }
    });
    cb!(on_live, |ui, sh, w| {
        let d = {
            let s = sh.lock().unwrap();
            let Some(idx) = usize::try_from(ui.get_sel()).ok() else { return };
            let Some(d) = s.devices.get(idx).cloned() else { return };
            if let Err(e) = ensure_device_usable(&s, idx) {
                toast(&w, e);
                return;
            }
            d
        };
        if channels(&d) > model::MAX_CANAIS {
            toast(&w, format!("{} excede o limite operacional de {} canais", d.name, model::MAX_CANAIS));
            return;
        }
        let (start, main) = (ui.get_v_sel().max(0) as usize, ui.get_stream() == "Principal");
        let urls: Vec<String> = (1..=channels(&d)).map(|n| rtsp::live_url(&d, n, main)).collect();
        if player::AVAILABLE.load(SeqCst) {
            player::set_device_name(&d.name);
            match player::play(&urls, start) {
                Ok(()) => {
                    sh.lock().unwrap().player_dev = d.name.clone();
                    ui.set_player_title(format!("{} — carregando canal {}/{}", d.name, start + 1, urls.len()).into());
                    ui.set_modal("".into());
                    ui.set_page("player".into());
                    return;
                }
                Err(e) => toast(&w, e),
            }
        }
        toast(&w, format!("Abrindo canal {} (← → troca de canal)", start + 1));
        if let Err(e) = rtsp::play_live_list(&urls, start) { toast(&w, e); }
    });
    cb!(on_player_nav, |ui, sh, w, delta| {
        match player::nav(delta, None) {
            Ok((p, n)) => {
                let name = sh.lock().unwrap().player_dev.clone();
                ui.set_player_title(format!("{name} — carregando canal {p}/{n}").into());
            }
            Err(e) => toast(&w, e),
        }
    });
    cb!(on_player_goto, |ui, sh, w, i| {
        match player::nav(0, Some(i.max(0) as usize)) {
            Ok((p, n)) => {
                let name = sh.lock().unwrap().player_dev.clone();
                ui.set_player_title(format!("{name} — carregando canal {p}/{n}").into());
            }
            Err(e) => toast(&w, e),
        }
    });
    cb!(on_grid_retry, |_ui, _sh, _w, i| {
        if let Ok(idx) = usize::try_from(i) {
            player::retry_grid_slot(idx);
        }
    });
    cb!(on_player_close, |ui, _sh, _w| {
        player::stop(); ui.window().set_fullscreen(false);
        let grid = ui.get_page() == "grid";
        ui.set_page("main".into()); ui.set_modal(if grid { "mosaic" } else { "view" }.into());
    });
    cb!(on_player_info, |ui, sh, _w| {
        player::mark_info_shown();
        let name = sh.lock().unwrap().player_dev.clone();
        let ch_txt = match player::current_channel() {
            Some((p, n)) => format!("canal {p}/{n} · "),
            None => String::new(),
        };
        ui.set_player_title(format!("{name} — {ch_txt}{}", player::info()).into());
    });
    cb!(on_player_fs, |ui, _sh, _w| { let w = ui.window(); w.set_fullscreen(!w.is_fullscreen()); });
    cb!(on_rename, |ui, sh, _w| {
        let mut s = sh.lock().unwrap();
        let Some(d) = dev_at(&s, ui.get_sel()) else { return };
        let ch = ui.get_v_sel() as u32 + 1;
        s.prompt = "rename".into();
        ui.set_pr_title("Renomear canal".into()); ui.set_pr_label(format!("Nome do canal {ch}").into()); ui.set_pr_label2("".into());
        ui.set_pr_secret(false);
        ui.set_pr_a(rtsp::load_titles(&s.conf, &d).get(&ch).cloned().unwrap_or_default().into());
        ui.set_pr_b("".into());
        ui.set_modal("prompt".into());
    });
    cb!(on_open_pass, |ui, sh, _w| {
        sh.lock().unwrap().prompt = "newpass".into();
        ui.set_pr_title("Alterar senha".into()); ui.set_pr_label("NOVA SENHA".into()); ui.set_pr_label2("REPITA".into());
        ui.set_pr_secret(true); ui.set_pr_a("".into()); ui.set_pr_b("".into());
        ui.set_modal("prompt".into());
    });
    cb!(on_prompt_ok, |ui, sh, w| {
        let (a, b) = (ui.get_pr_a().to_string(), ui.get_pr_b().to_string());
        let mut s = sh.lock().unwrap();
        match s.prompt.as_str() {
            "rename" => {
                if let Some(idx) = usize::try_from(ui.get_sel()).ok()
                    && let Some(d) = s.devices.get(idx).cloned()
                {
                    if let Err(e) = ensure_device_usable(&s, idx) {
                        toast(&w, e);
                        return;
                    }
                    rtsp::save_title(&s.conf, &d, ui.get_v_sel() as u32 + 1, a.trim());
                    ui.set_v_ch(ModelRc::new(VecModel::from(view_rows(&s, &d))));
                }
                ui.set_modal("view".into());
            }
            "newpass" => {
                if let Err(e) = apply_new_pass(&mut s, &a, &b) {
                    toast(&w, e);
                    return;
                }
                ui.set_modal("".into());
                toast(&w, "Senha alterada");
            }
            "import" => {
                let Some(p) = s.import_path.clone() else { return };
                match prepare_import_from_path(&mut s, &p, &a) {
                    Ok((cur_n, new_n)) => {
                        ui.set_im_text(format!("Substituir {cur_n} dispositivo(s) atual(is) por {new_n} do backup?").into());
                        ui.set_modal("import_confirm".into());
                    }
                    Err(e) => toast(&w, e),
                }
            }
            _ => {}
        }
    });
    cb!(on_import_ok, |ui, sh, w| {
        let bak_path = {
            let mut s = sh.lock().unwrap();
            if s.pending_import.is_none() {
                ui.set_modal("".into());
                return;
            }
            match commit_import(&mut s) {
                Ok(p) => {
                    ui.set_sel(-1);
                    rebuild(&ui, &s);
                    p
                }
                Err(e) => {
                    toast(&w, e);
                    return;
                }
            }
        };
        ui.set_modal("".into());
        toast(&w, format!("Backup importado. Cópia anterior: {}", bak_path.display()));
        ensure_workers_running(&w, &sh);
    });

    // ---------- playback ----------
    cb!(on_open_playback, |ui, _sh, _w| {
        let now = chrono::Local::now();
        ui.set_p_date(now.format("%Y-%m-%d").to_string().into());
        ui.set_p_time(now.format("%H:%M").to_string().into());
        ui.set_modal("playback".into());
    });
    cb!(on_do_playback, |ui, sh, w, download| {
        let Some(d) = dev_at(&sh.lock().unwrap(), ui.get_sel()) else { return };
        let ch = ui.get_v_sel() as u32 + 1;
        let start = chrono::NaiveDateTime::parse_from_str(&format!("{} {}", ui.get_p_date().trim(), ui.get_p_time().trim()), "%Y-%m-%d %H:%M");
        let dur = ui.get_p_dur().trim().parse::<u32>().ok().filter(|&m| rtsp::duration_secs(m).is_some());
        let (Ok(start), Some(dur)) = (start, dur) else {
            toast(&w, format!("Data/hora ou duração inválidas (1..={} min)", rtsp::MAX_MINUTOS));
            return;
        };
        let Some(end) = chrono::Duration::try_minutes(i64::from(dur)).and_then(|dt| start.checked_add_signed(dt)) else {
            toast(&w, "Intervalo de data/duração fora do limite");
            return;
        };
        let f = "%Y_%m_%d_%H_%M_%S";
        let url = rtsp::playback_url(&d, ch, &start.format(f).to_string(), &end.format(f).to_string());
        ui.set_modal("view".into());
        let w = w.clone();
        std::thread::spawn(move || {
            if download {
                let name = format!("{}_c{ch}_{}.mp4", d.name.replace(' ', "_"), start.format("%Y%m%d_%H%M"));
                let Some(p) = rfd::FileDialog::new().set_file_name(name).add_filter("MP4", &["mp4"]).save_file() else { return };
                toast(&w, "Baixando… (aguarde)");
                let ok = rtsp::download(&url, &p, dur);
                toast(&w, if ok { format!("Salvo em {}", p.display()) } else { "Falha no download".into() });
            } else if let Err(e) = rtsp::play_mpv(&url, false, &[]) { toast(&w, e); }
        });
    });

    // ---------- PTZ ----------
    cb!(on_open_ptz, |ui, sh, w| {
        let (d, ch, prof, ptz_epoch) = {
            let mut s = sh.lock().unwrap();
            let Some(d) = dev_at(&s, ui.get_sel()) else { return };
            let ch = ui.get_v_sel().max(0) as u32 + 1;
            let Some(prof) = confirmed_profile(&d, ch) else {
                toast(&w, "PTZ desabilitado: canal sem perfil ONVIF confirmado");
                return;
            };
            stop_and_invalidate_ptz(&mut s, &w);
            (d, ch, prof, s.ptz_gen)
        };
        let _ = ch;
        ui.set_z_ready(false); ui.set_z_zoom(false); ui.set_z_info("Conectando ao ONVIF…".into());
        ui.set_modal("ptz".into());
        let sh2 = sh.clone();
        let w = w.clone();
        std::thread::spawn(move || {
            let mut p = onvif::Ptz::new(&d.ip, &d.user, &d.pass);
            match p.connect(&prof) {
                Ok(()) => {
                    let z = p.has_zoom;
                    let arc = Arc::new(p);
                    {
                        let mut s = sh2.lock().unwrap();
                        if s.ptz_gen != ptz_epoch { return; }
                        s.ptz = Some(arc);
                    }
                    let sh3 = sh2.clone();
                    let _ = w.upgrade_in_event_loop(move |ui| {
                        if sh3.lock().unwrap().ptz_gen != ptz_epoch || ui.get_modal() != "ptz" { return; }
                        ui.set_z_ready(true); ui.set_z_zoom(z);
                        ui.set_z_info("Segure o botão para mover; solte para parar.".into());
                    });
                }
                Err(e) => {
                    let sh3 = sh2.clone();
                    let _ = w.upgrade_in_event_loop(move |ui| {
                        if sh3.lock().unwrap().ptz_gen != ptz_epoch || ui.get_modal() != "ptz" { return; }
                        ui.set_z_info(format!("Falha ONVIF: {e}").into());
                    });
                }
            }
        });
    });
    cb!(on_ptz_move, |_ui, sh, w, x, y, z| {
        let (target, ptz_epoch, move_stop) = {
            let mut s = sh.lock().unwrap();
            let Some(target) = s.ptz.clone() else { return };
            cancel_ptz_move(&mut s);
            let flag = Arc::new(AtomicBool::new(false));
            s.ptz_move_stop = Some(flag.clone());
            (target, s.ptz_gen, flag)
        };
        let cmd = (x as f64, y as f64, z as f64);
        if !enqueue_ptz_move_if_active(&sh, &target, ptz_epoch, &move_stop, cmd, &w) {
            return;
        }
        let sh2 = sh.clone();
        let w2 = w.clone();
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(Duration::from_millis(600));
                if !enqueue_ptz_move_if_active(&sh2, &target, ptz_epoch, &move_stop, cmd, &w2) {
                    break;
                }
            }
        });
    });
    cb!(on_ptz_stop, |_ui, sh, w| {
        let mut s = sh.lock().unwrap();
        enqueue_ptz_stop(&mut s, &w);
    });
    cb!(on_ptz_close, |ui, sh, w| {
        let mut s = sh.lock().unwrap();
        stop_and_invalidate_ptz(&mut s, &w);
        ui.set_modal("view".into());
    });

    // ---------- diagnóstico ----------
    cb!(on_open_diag, |ui, sh, w| {
        let (d, stop) = {
            let mut s = sh.lock().unwrap();
            let Some(idx) = usize::try_from(ui.get_sel()).ok() else { return };
            let Some(d) = s.devices.get(idx).cloned() else { return };
            if let Err(e) = ensure_device_usable(&s, idx) {
                toast(&w, e);
                return;
            }
            if channels(&d) > model::MAX_CANAIS {
                toast(&w, format!("{} excede o limite operacional de {} canais", d.name, model::MAX_CANAIS));
                return;
            }
            s.diag_stop.store(true, SeqCst);
            let stop = Arc::new(AtomicBool::new(false));
            s.diag_stop = stop.clone();
            (d, stop)
        };
        let n = channels(&d);
        ui.set_d_title(format!("Diagnóstico — {}", d.name).into());
        ui.set_d_info("Sondando canais…".into());
        ui.set_d_rows(ModelRc::new(VecModel::from((1..=n).map(|c| DiagRow { ch: c as i32, status: "…".into() }).collect::<Vec<_>>())));
        ui.set_modal("diag".into());
        let sh2 = sh.clone();
        let w = w.clone();
        std::thread::spawn(move || {
            let mut ok = 0;
            probe_all(&d, false, &stop, |c, on| {
                if on { ok += 1; }
                let stop_c = stop.clone();
                let sh_c = sh2.clone();
                let _ = w.upgrade_in_event_loop(move |ui| {
                    if !diag_is_active(&sh_c.lock().unwrap(), &stop_c, &ui.get_modal()) {
                        return;
                    }
                    ui.get_d_rows().set_row_data(c as usize - 1, DiagRow { ch: c as i32, status: if on { "ONLINE" } else { "OFFLINE" }.into() });
                });
            });
            if !stop.load(SeqCst) {
                let stop_c = stop.clone();
                let sh_c = sh2.clone();
                let _ = w.upgrade_in_event_loop(move |ui| {
                    if !diag_is_active(&sh_c.lock().unwrap(), &stop_c, &ui.get_modal()) {
                        return;
                    }
                    ui.set_d_info(format!("{ok} de {n} canais online").into());
                });
            }
        });
    });
    cb!(on_diag_cancel, |_ui, sh, _w| { sh.lock().unwrap().diag_stop.store(true, SeqCst); });

    // ---------- backup ----------
    cb!(on_open_backup, |ui, _sh, _w| { ui.set_modal("backup".into()); });
    cb!(on_export_bak, |ui, sh, w| {
        ui.set_modal("".into());
        let sh = sh.clone();
        let w = w.clone();
        std::thread::spawn(move || {
            let Some(p) = rfd::FileDialog::new().set_file_name("monitor-backup.bak").save_file() else { return };
            let (conf, devs, pw) = {
                let s = sh.lock().unwrap();
                (s.conf.clone(), s.devices.clone(), s.pw.clone())
            };
            let r = export_backup(&conf, &devs, &pw, &p);
            toast(&w, match r { Ok(()) => format!("Backup salvo em {}", p.display()), Err(e) => format!("Erro: {e}") });
        });
    });
    cb!(on_import_bak, |ui, sh, w| {
        ui.set_modal("".into());
        let st = sh.clone();
        let _ = w;
        let w = ui.as_weak();
        std::thread::spawn(move || {
            let Some(p) = rfd::FileDialog::new().add_filter("Backup", &["bak"]).pick_file() else { return };
            st.lock().unwrap().import_path = Some(p);
            st.lock().unwrap().prompt = "import".into();
            let _ = w.upgrade_in_event_loop(|ui| {
                ui.set_pr_title("Importar backup".into()); ui.set_pr_label("SENHA DO BACKUP".into()); ui.set_pr_label2("".into());
                ui.set_pr_secret(true); ui.set_pr_a("".into()); ui.set_pr_b("".into());
                ui.set_modal("prompt".into());
            });
        });
    });

    // ---------- mosaico / mural ----------
    cb!(on_open_mosaic, |ui, sh, w| {
        let mut s = sh.lock().unwrap();
        if let Some(msg) = conflict_summary(&s.devices) {
            toast(&w, format!("Resolva o conflito antes de abrir o mosaico ({msg})"));
            return;
        }
        if let Some(d) = s.devices.iter().find(|d| channels(d) > model::MAX_CANAIS) {
            toast(&w, format!("{} excede o limite operacional de {} canais", d.name, model::MAX_CANAIS));
            return;
        }
        let mut chans = vec![]; let mut rows = vec![];
        for (i, d) in s.devices.iter().enumerate() {
            let t = rtsp::load_titles(&s.conf, d);
            for c in 1..=channels(d) {
                chans.push((i, c));
                rows.push(ChRow {
                    label: format!("{} — Canal {c}{}", d.name, t.get(&c).map(|x| format!(" ({x})")).unwrap_or_default()).into(),
                    on: false,
                    ptz: false,
                });
            }
        }
        s.msel = vec![false; chans.len()]; s.chans = chans;
        ui.set_m_ch(ModelRc::new(VecModel::from(rows)));
        ui.set_modal("mosaic".into());
    });
    cb!(on_mosaic_toggle, |ui, sh, _w, i| {
        let mut s = sh.lock().unwrap();
        let i = i as usize;
        if i >= s.msel.len() { return; }
        s.msel[i] = !s.msel[i];
        let m = ui.get_m_ch();
        if let Some(mut r) = m.row_data(i) { r.on = s.msel[i]; m.set_row_data(i, r); }
    });
    cb!(on_mosaic_clear, |ui, sh, _w| {
        let mut s = sh.lock().unwrap();
        s.msel.iter_mut().for_each(|x| *x = false);
        let m = ui.get_m_ch();
        for i in 0..m.row_count() { if let Some(mut r) = m.row_data(i) { r.on = false; m.set_row_data(i, r); } }
    });
    cb!(on_mosaic_live, |ui, sh, w| {
        let main = ui.get_stream() == "Principal";
        let s = sh.lock().unwrap();
        let sel: Vec<(String, String)> = s.chans.iter().zip(&s.msel).filter(|(_, on)| **on)
            .map(|(&(i, c), _)| (format!("{} C{c}", s.devices[i].name), rtsp::live_url(&s.devices[i], c, main))).collect();
        if sel.is_empty() { toast(&w, "Marque ao menos uma câmera"); return; }
        ui.set_modal("".into());
        let (cols, rows) = grid(sel.len());
        if player::AVAILABLE.load(SeqCst) {
            // muitas células: substream (decodificação em CPU não aguenta vários streams principais)
            let urls: Vec<String> = s.chans.iter().zip(&s.msel).filter(|(_, on)| **on)
                .map(|(&(i, c), _)| rtsp::live_url(&s.devices[i], c, main && sel.len() <= 4)).collect();
            ui.set_grid_cols(cols as i32); ui.set_grid_rows(rows as i32);
            ui.set_grid_titles(ModelRc::new(VecModel::from(sel.iter().map(|(t, _)| slint::SharedString::from(t.as_str())).collect::<Vec<_>>())));
            if player::play_grid(urls, cols, rows) {
                ui.set_page("grid".into());
                return;
            }
        }
        for (k, (title, url)) in sel.iter().enumerate() {
            let (c, r) = (k % cols, k / cols);
            let px = if cols > 1 { c * 100 / (cols - 1) } else { 50 };
            let py = if rows > 1 { r * 100 / (rows - 1) } else { 50 };
            let extra = vec!["--ontop".into(), format!("--autofit={}%x{}%", 100 / cols, 100 / rows), format!("--geometry={px}%:{py}%"), format!("--title={title}")];
            if let Err(e) = rtsp::play_mpv(url, true, &extra) { toast(&w, e); break; }
        }
    });
    cb!(on_mosaic_wall, |ui, sh, w| {
        let main = ui.get_stream() == "Principal";
        let mut s = sh.lock().unwrap();
        let sel: Vec<(String, String)> = s.chans.iter().zip(&s.msel).filter(|(_, on)| **on)
            .map(|(&(i, c), _)| (format!("{} — C{c}", s.devices[i].name), rtsp::live_url(&s.devices[i], c, main))).collect();
        if sel.is_empty() { toast(&w, "Marque ao menos uma câmera"); return; }
        let (cols, rows) = grid(sel.len());
        ui.set_wall_cols(cols as i32); ui.set_wall_rows(rows as i32);
        ui.set_wall(ModelRc::new(VecModel::from(sel.iter().map(|(t, _)| WallTile {
            title: t.as_str().into(),
            img: Default::default(),
            has_img: false,
            err: false,
            last_ok: "".into(),
        }).collect::<Vec<_>>())));
        ui.set_modal("".into()); ui.set_page("wall".into());
        s.wall_stop.store(true, SeqCst);
        let stop = Arc::new(AtomicBool::new(false));
        s.wall_stop = stop.clone();
        let sh2 = sh.clone();
        let w = w.clone();
        let h = std::thread::spawn(move || {
            let Ok(dir) = rtsp::private_dir() else { return };
            let mut failures = vec![0u32; sel.len()];
            let mut next_due = vec![Instant::now(); sel.len()];
            let mut seq = 0u64;
            while !stop.load(SeqCst) {
                let now = Instant::now();
                let due: Vec<(usize, String)> = sel
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| next_due[*i] <= now)
                    .map(|(i, (_, u))| (i, u.clone()))
                    .collect();
                for chunk in due.chunks(4) {
                    if stop.load(SeqCst) { break; }
                    let results: Vec<(usize, bool)> = std::thread::scope(|sc| {
                        let mut hs = Vec::with_capacity(chunk.len());
                        for (i, url) in chunk {
                            seq = seq.wrapping_add(1);
                            let p = dir.join(format!("{i}-{seq}.jpg"));
                            let (w, stop, sh_c) = (w.clone(), stop.clone(), sh2.clone());
                            let url = url.clone();
                            let i = *i;
                            hs.push(sc.spawn(move || {
                                let snap_ok = rtsp::snapshot(&url, &p);
                                if stop.load(SeqCst) {
                                    let _ = std::fs::remove_file(&p);
                                    return (i, false);
                                }
                                let (tx, rx) = mpsc::sync_channel(1);
                                let p_cb = p.clone();
                                let res = w.upgrade_in_event_loop(move |ui| {
                                    let mut valid = false;
                                    let active = wall_is_active(&sh_c.lock().unwrap(), &stop, &ui.get_page());
                                    if active {
                                        let m = ui.get_wall();
                                        if let Some(mut t) = m.row_data(i) {
                                            let now_str = chrono::Local::now().format("%H:%M:%S").to_string();
                                            valid = apply_wall_tile(&mut t, snap_ok, &p_cb, &now_str);
                                            m.set_row_data(i, t);
                                        }
                                    }
                                    let _ = std::fs::remove_file(&p_cb);
                                    let _ = tx.send(valid);
                                });
                                if res.is_err() {
                                    let _ = std::fs::remove_file(&p);
                                    return (i, false);
                                }
                                (i, rx.recv_timeout(Duration::from_secs(3)).unwrap_or(false))
                            }));
                        }
                        hs.into_iter().filter_map(|h| h.join().ok()).collect()
                    });
                    let done_at = Instant::now();
                    for (i, valid) in results {
                        if valid {
                            failures[i] = 0;
                            next_due[i] = done_at + Duration::from_secs(10);
                        } else {
                            failures[i] = failures[i].saturating_add(1);
                            next_due[i] = done_at + rtsp::retry_delay(failures[i]);
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(200));
            }
            let _ = std::fs::remove_dir_all(&dir);
        });
        s.wall_threads.push(h);
    });
    cb!(on_close_wall, |ui, sh, _w| {
        sh.lock().unwrap().wall_stop.store(true, SeqCst);
        ui.set_page("main".into());
    });

    {
        let sh_close = sh.clone();
        let w_close = ui.as_weak();
        ui.window().on_close_requested(move || {
            let mut s = sh_close.lock().unwrap();
            s.diag_stop.store(true, SeqCst);
            s.wall_stop.store(true, SeqCst);
            stop_and_invalidate_ptz(&mut s, &w_close);
            drop(s);
            ptz_flush();
            slint::CloseRequestResponse::HideWindow
        });
    }

    ui.run()?;
    let (wall_threads, thumbs_dir) = {
        let mut s = sh.lock().unwrap();
        s.diag_stop.store(true, SeqCst);
        s.wall_stop.store(true, SeqCst);
        stop_and_invalidate_ptz(&mut s, &ui.as_weak());
        (std::mem::take(&mut s.wall_threads), s.thumbs_dir.take())
    };
    ptz_flush();
    for h in wall_threads {
        let _ = h.join();
    }
    if let Some(d) = thumbs_dir {
        let _ = std::fs::remove_dir_all(d);
    }
    Ok(())
}

#[cfg(test)]
mod t {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    fn dev(name: &str, ip: &str, max: u32) -> Device {
        Device {
            name: name.into(),
            typ: "dvr".into(),
            ip: ip.into(),
            user: "admin".into(),
            pass: "1234".into(),
            max,
            port: 554,
            brand: "dahua".into(),
        }
    }

    #[test]
    fn n01_lock_exclusivo_dois_processos_e_troca_de_senha() {
        let dir = rtsp::private_dir().unwrap();
        let src_dir = rtsp::private_dir().unwrap();
        let legacy = src_dir.join("devices.conf");
        std::fs::write(&legacy, "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCam1|dvr|192.168.0.10|u|p|4|554|dahua\n").unwrap();

        if std::env::var_os("SKALD_CHILD_LOCK_CHECK").as_deref() == Some(std::ffi::OsStr::new("1")) {
            let dir_p = PathBuf::from(std::env::var_os("SKALD_TEST_DIR").unwrap());
            assert!(lock_conf(&dir_p).is_err(), "processo filho não deve obter lock");
            return;
        }

        // Sem cadastro ainda: A trava antes de migrar
        let lock_a = lock_conf(&dir).unwrap();
        // Processo B (filho real) não consegue obter lock nem migrar/salvar enquanto A está ativo
        let exe = std::env::current_exe().unwrap();
        let mut child = std::process::Command::new(exe)
            .args(["--exact", "t::n01_lock_exclusivo_dois_processos_e_troca_de_senha"])
            .env("SKALD_CHILD_LOCK_CHECK", "1")
            .env("SKALD_TEST_DIR", &dir)
            .env("SKALD_TEST_LEG", &src_dir)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("processo filho excedeu o prazo no teste de trava");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(status.success(), "filho falhou: {status}");
        assert!(!dir.join("devices.conf").exists());

        // A migra e troca senha
        migrate_from(&dir, &legacy, None).unwrap();
        let raw = read_conf(&dir).unwrap();
        let ConfKind::Legacy(devs) = classify_conf(raw).unwrap() else { panic!("esperava legado"); };
        save(&dir, &devs, "nova_senha_A").unwrap();
        drop(lock_a);

        // Após saída de A, B obtém lock e lê nova versão
        let _lock_b = lock_conf(&dir).unwrap();
        let raw_b = read_conf(&dir).unwrap().unwrap();
        let dec = crypto::decrypt(&raw_b, "nova_senha_A").unwrap();
        assert_eq!(model::parse(&dec).unwrap(), devs);
        assert!(dir.join("devices.lock").exists(), "arquivo de trava não é apagado");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&src_dir);
    }

    #[test]
    fn e03_read_conf_e_migrate_protegem_cadastro_contra_falhas() {
        let dir = rtsp::private_dir().unwrap();
        let src_dir = rtsp::private_dir().unwrap();
        let legacy = src_dir.join("devices.conf");

        // Ausência confirmada -> None
        assert_eq!(read_conf(&dir).unwrap(), None);

        // Diretório no lugar de devices.conf -> Erro
        std::fs::create_dir_all(dir.join("devices.conf")).unwrap();
        assert!(read_conf(&dir).is_err());
        assert!(migrate_from(&dir, &legacy, None).is_err());
        std::fs::remove_dir(dir.join("devices.conf")).unwrap();

        // Link simbólico pendente -> Erro
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.join("nao_existe"), dir.join("devices.conf")).unwrap();
            assert!(read_conf(&dir).is_err());
            std::fs::remove_file(dir.join("devices.conf")).unwrap();
        }

        // Bytes UTF-8 inválidos -> Erro e bytes intactos
        let bad_utf8 = [0xffu8, 0xfe, 0xfd];
        std::fs::write(dir.join("devices.conf"), bad_utf8).unwrap();
        assert!(read_conf(&dir).is_err());
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), bad_utf8);

        // Arquivo em branco -> Erro e bytes intactos
        std::fs::write(dir.join("devices.conf"), b"   \n").unwrap();
        assert!(read_conf(&dir).is_err());
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), b"   \n");
        std::fs::remove_file(dir.join("devices.conf")).unwrap();

        // Legado truncado / inválido -> erro com linha sem dados sensíveis
        let bad_legacy = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCam1|dvr|1.2.3.4|segredo_u|segredo_p|abc\n";
        std::fs::write(&legacy, bad_legacy).unwrap();
        migrate_from(&dir, &legacy, None).unwrap();
        let raw = read_conf(&dir).unwrap();
        let err = classify_conf(raw).err().unwrap();
        assert!(err.contains("linha 2"), "erro: {err}");
        assert!(!err.contains("segredo_u") && !err.contains("segredo_p"));
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), bad_legacy.as_bytes());
        std::fs::remove_file(dir.join("devices.conf")).unwrap();

        // Legado válido -> migra sem sobrescrever destino existente
        let ok_legacy = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCam1|dvr|1.2.3.4|u|p|4|554|dahua\n";
        std::fs::write(&legacy, ok_legacy).unwrap();
        migrate_from(&dir, &legacy, None).unwrap();
        let raw = read_conf(&dir).unwrap();
        assert!(matches!(classify_conf(raw).unwrap(), ConfKind::Legacy(v) if v.len() == 1));
        std::fs::write(&legacy, b"OUTRO").unwrap();
        migrate_from(&dir, &legacy, None).unwrap();
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), ok_legacy.as_bytes());

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&src_dir);
    }

    #[test]
    fn e09_nomes_duplicados_e_colisao_titles_path() {
        let dup = vec![dev("Entrada", "1.2.3.4", 4), dev("Entrada", "1.2.3.5", 4)];
        assert!(check_names(&dup).is_err());
        let norm_col = vec![dev("Casa 1", "1.2.3.4", 4), dev("Casa_1", "1.2.3.5", 4)];
        assert!(check_names(&norm_col).is_err());
        let ok = vec![dev("Casa 1", "1.2.3.4", 4), dev("Casa 2", "1.2.3.5", 4)];
        assert!(check_names(&ok).is_ok());
    }

    #[test]
    fn e27_e11_save_atomico_e_copia_backup_em_falha() {
        let dir = rtsp::private_dir().unwrap();
        let orig = vec![dev("Original", "10.0.0.1", 8)];
        save(&dir, &orig, "pw_local").unwrap();
        let orig_bytes = std::fs::read(dir.join("devices.conf")).unwrap();

        // Força falha no rename colocando um diretório não vazio ou erro de escrita com nome inválido
        let sub = dir.join("readonly_dir");
        std::fs::create_dir_all(&sub).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o555)).unwrap();
            assert!(save(&sub, &orig, "pw").is_err());
            std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        // Força falha no rename substituindo devices.conf por diretório e garante limpeza de .tmp
        let rename_dir = rtsp::private_dir().unwrap();
        std::fs::create_dir_all(rename_dir.join("devices.conf")).unwrap();
        assert!(save(&rename_dir, &orig, "pw").is_err());
        let sobras: Vec<_> = std::fs::read_dir(&rename_dir).unwrap().flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp")).collect();
        assert!(sobras.is_empty(), "temporário deve ser removido após falha de rename");
        let _ = std::fs::remove_dir_all(&rename_dir);

        // Cadastro original intacto
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), orig_bytes);

        // Cópia recuperável antes da importação preserva lista e senha anteriores (com senhas distintas)
        let bak = save_backup_copy(&S {
            conf: dir.clone(), devices: orig.clone(), pw: "pw_local".into(), ..Default::default()
        }).unwrap();
        assert_eq!(std::fs::read(&bak).unwrap(), orig_bytes);
        let novo = vec![dev("Importado", "10.0.0.2", 4)];
        save(&dir, &novo, "pw_local").unwrap();
        let bak_txt = crypto::decrypt(&std::fs::read_to_string(&bak).unwrap(), "pw_local").unwrap();
        assert_eq!(model::parse(&bak_txt).unwrap(), orig);
        save(&dir, &orig, "pw_local").unwrap();

        // Rejeição de backup vazio, só cabeçalho ou misto com cabeçalho falso via prepare_import_from_path
        let empty_bak = dir.join("empty.bak");
        std::fs::write(&empty_bak, format!("BKP:{}", crypto::encrypt("", "pw_bak").unwrap())).unwrap();
        let hdr_bak = dir.join("hdr.bak");
        std::fs::write(&hdr_bak, format!("BKP:{}", crypto::encrypt("# name|type|ip|user|pass|max_channels|rtsp_port|brand\n", "pw_bak").unwrap())).unwrap();
        let mixed_bak = dir.join("mixed.bak");
        std::fs::write(
            &mixed_bak,
            format!(
                "BKP:{}",
                crypto::encrypt(
                    "# name|type|ip|user|pass|max_channels|rtsp_port|brand\n# name|dvr|a.local|u|x|1|554|dahua\nValida|dvr|10.0.0.5|u|p|4|554|dahua\n",
                    "pw_bak"
                ).unwrap()
            ),
        ).unwrap();
        let bad_bak = dir.join("bad.bak");
        std::fs::write(&bad_bak, format!("BKP:{}", crypto::encrypt("X|dvr|1.2.3.4|u|p\n", "pw_bak").unwrap())).unwrap();
        let ok_bak = dir.join("ok.bak");
        let novo_bak = vec![dev("Importado1", "10.0.0.2", 4), dev("Importado2", "10.0.0.3", 8)];
        std::fs::write(&ok_bak, format!("BKP:{}", crypto::encrypt(&model::serialize(&novo_bak), "pw_bak").unwrap())).unwrap();

        let mut st = S {
            conf: dir.clone(),
            devices: orig.clone(),
            pw: "pw_local".into(),
            ..Default::default()
        };
        assert!(prepare_import_from_path(&mut st, &empty_bak, "pw_bak").is_err());
        assert!(st.pending_import.is_none());
        assert_eq!(st.devices, orig);
        assert!(prepare_import_from_path(&mut st, &hdr_bak, "pw_bak").is_err());
        assert!(prepare_import_from_path(&mut st, &mixed_bak, "pw_bak").is_err());
        assert_eq!(st.devices, orig);
        assert!(prepare_import_from_path(&mut st, &bad_bak, "pw_bak").is_err());
        assert!(prepare_import_from_path(&mut st, &ok_bak, "errada").is_err());

        // Backup válido prepara pendência sem alterar lista até confirmar
        assert_eq!(prepare_import_from_path(&mut st, &ok_bak, "pw_bak").unwrap(), (1, 2));
        assert_eq!(st.devices, orig);
        // Cancelar limpa pendência
        st.pending_import = None;
        assert_eq!(st.devices, orig);

        // Confirmar gera .bak recuperável com senha local e salva nova lista
        assert_eq!(prepare_import_from_path(&mut st, &ok_bak, "pw_bak").unwrap(), (1, 2));
        let bak2 = commit_import(&mut st).unwrap();
        assert_eq!(st.devices, novo_bak);
        assert!(st.need_thumbs);
        let bak2_txt = crypto::decrypt(&std::fs::read_to_string(&bak2).unwrap(), "pw_local").unwrap();
        assert_eq!(model::parse(&bak2_txt).unwrap(), orig);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn e03_ambiguidade_cabecalho_falso_preserva_bytes_legado() {
        let dir = rtsp::private_dir().unwrap();
        let conf_file = dir.join("devices.conf");
        let raw_bytes = b"# name|type|ip|user|pass|max_channels|rtsp_port|brand\n# name|dvr|a.local|u|x|1|554|dahua\n";
        std::fs::write(&conf_file, raw_bytes).unwrap();
        let raw = read_conf(&dir).unwrap();
        assert!(classify_conf(raw).is_err());
        assert_eq!(std::fs::read(&conf_file).unwrap(), raw_bytes);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn e09_e11_copia_legado_cifrada_em_edicao_exclusao_e_importacao() {
        let raw = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\r\nEntrada|dvr|10.0.0.1|u|senha-ficticia|4|554|dahua\r\nEntrada|dvr|10.0.0.2|u|outra|4|554|dahua\r\n";
        for acao in ["editar", "excluir", "importar"] {
            let dir = rtsp::private_dir().unwrap();
            let conf = dir.join("devices.conf");
            std::fs::write(&conf, raw).unwrap();
            let ck = classify_conf(read_conf(&dir).unwrap()).unwrap();
            let mut st = S { conf: dir.clone(), ..Default::default() };
            complete_login(&mut st, &ck, "local", "local").unwrap();
            let anterior = st.devices.clone();
            let novo = dev("Sul", "10.0.0.1", 4);
            match acao {
                "editar" => {
                    st.editing = Some(0);
                    apply_save_form(&mut st, novo).unwrap();
                }
                "excluir" => {
                    request_delete_target(&mut st, 0, "").unwrap();
                    confirm_delete(&mut st, "").unwrap();
                }
                _ => {
                    st.pending_import = Some(vec![novo]);
                    // Uma leitura inválida na hora da cópia deve abortar a substituição.
                    std::fs::write(&conf, b"\xff").unwrap();
                    assert!(commit_import(&mut st).is_err());
                    assert_eq!(std::fs::read(&conf).unwrap(), b"\xff");
                    assert_eq!(st.devices, anterior);
                    assert!(st.legacy_unencrypted);
                    std::fs::write(&conf, raw).unwrap();
                    commit_import(&mut st).unwrap();
                }
            }
            let mut backups = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path())
                .filter(|p| p.extension().is_some_and(|ext| ext == "bak"));
            let copia = std::fs::read_to_string(backups.next().unwrap()).unwrap();
            assert!(backups.next().is_none());
            assert!(!copia.contains("senha-ficticia"), "{acao}");
            assert_eq!(crypto::decrypt(&copia, "local").unwrap(), raw);
            let mut recuperado = S { conf: dir.clone(), ..Default::default() };
            complete_login(&mut recuperado, &classify_conf(Some(copia)).unwrap(), "local", "").unwrap();
            assert_eq!(recuperado.devices, anterior);
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn e09_cadastro_legado_e_cifrado_com_conflito_abre_recuperacao_e_preserva_original() {
        let dir = rtsp::private_dir().unwrap();
        let conf_file = dir.join("devices.conf");
        let legacy_raw = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nEntrada|dvr|10.0.0.1|u|p|4|554|dahua\nEntrada|dvr|10.0.0.2|u|p|4|554|dahua\n";
        std::fs::write(&conf_file, legacy_raw).unwrap();

        let ck = classify_conf(read_conf(&dir).unwrap()).unwrap();
        let mut st = S { conf: dir.clone(), ..Default::default() };
        let msg = complete_login(&mut st, &ck, "1234", "1234").unwrap().expect("deve identificar conflito");
        assert!(msg.contains("1, 2"), "msg: {msg}");
        assert!(st.legacy_unencrypted);
        assert!(!st.need_thumbs);
        // Preserva o arquivo original no disco enquanto não resolver
        assert_eq!(std::fs::read(&conf_file).unwrap(), legacy_raw.as_bytes());
        // Impede abrir destino ambíguo
        assert!(ensure_device_usable(&st, 0).is_err());
        assert!(ensure_device_usable(&st, 1).is_err());

        // Edição resolvendo o conflito salva cifrado e habilita workers
        st.editing = Some(0);
        apply_save_form(&mut st, dev("Entrada Sul", "10.0.0.1", 4)).unwrap();
        assert!(!st.legacy_unencrypted);
        assert!(!has_conflicts(&st.devices));
        assert!(st.need_thumbs);
        assert!(ensure_device_usable(&st, 0).is_ok());

        // Cadastro cifrado com dois pares em conflito permite corrigir um par por vez
        let two_pairs = vec![
            dev("Casa 1", "10.0.0.1", 4),
            dev("Casa_1", "10.0.0.2", 4),
            dev("Portao", "10.0.0.3", 4),
            dev("Portao", "10.0.0.4", 4),
        ];
        save_write_raw(&dir, &two_pairs, "1234").unwrap();
        let ck2 = classify_conf(read_conf(&dir).unwrap()).unwrap();
        let mut st2 = S { conf: dir.clone(), ..Default::default() };
        let msg2 = complete_login(&mut st2, &ck2, "1234", "1234").unwrap().unwrap();
        assert!(msg2.contains("1, 2, 3, 4"));
        st2.editing = Some(0);
        apply_save_form(&mut st2, dev("Casa Norte", "10.0.0.1", 4)).unwrap();
        assert!(has_conflicts(&st2.devices));
        st2.editing = Some(2);
        apply_save_form(&mut st2, dev("Portao Sul", "10.0.0.3", 4)).unwrap();
        assert!(!has_conflicts(&st2.devices));
        assert!(st2.need_thumbs);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn e27_memoria_intacta_apos_falha_de_gravacao_em_todos_caminhos() {
        let dir = rtsp::private_dir().unwrap();
        let orig = vec![dev("CamA", "10.0.0.1", 4), dev("CamB", "10.0.0.2", 4)];
        save(&dir, &orig, "pw_antiga").unwrap();

        let mut st = S {
            conf: dir.clone(),
            devices: orig.clone(),
            pw: "pw_antiga".into(),
            ..Default::default()
        };

        // Força falha substituindo devices.conf por diretório
        std::fs::remove_file(dir.join("devices.conf")).unwrap();
        std::fs::create_dir_all(dir.join("devices.conf")).unwrap();

        // 1) Inclusão
        st.editing = None;
        assert!(apply_save_form(&mut st, dev("CamC", "10.0.0.3", 4)).is_err());
        assert_eq!(st.devices, orig);
        // 2) Edição
        st.editing = Some(0);
        assert!(apply_save_form(&mut st, dev("CamA2", "10.0.0.9", 4)).is_err());
        assert_eq!(st.devices, orig);
        // 3) Exclusão
        st.pending_delete = Some((0, orig[0].clone()));
        assert!(confirm_delete(&mut st, "").is_err());
        assert_eq!(st.devices, orig);
        // 4) Troca de senha
        assert!(apply_new_pass(&mut st, "pw_nova", "pw_nova").is_err());
        assert_eq!(st.pw, "pw_antiga");
        // 5) Importação
        st.pending_import = Some(vec![dev("Outra", "10.0.0.8", 4)]);
        assert!(commit_import(&mut st).is_err());
        assert_eq!(st.devices, orig);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn e05_export_bak_protege_cadastro_e_aliases_e_falha_escrita() {
        let dir = rtsp::private_dir().unwrap();
        let out_dir = rtsp::private_dir().unwrap();
        let ds = vec![dev("Cam1", "10.0.0.1", 4)];
        save(&dir, &ds, "pw123").unwrap();
        let orig_conf_bytes = std::fs::read(dir.join("devices.conf")).unwrap();
        let _lock = lock_conf(&dir).unwrap();

        // Destino direto, symlink, hardlink e devices.lock são recusados
        assert!(export_backup(&dir, &ds, "pw123", &dir.join("devices.conf")).is_err());
        assert!(export_backup(&dir, &ds, "pw123", &dir.join("devices.lock")).is_err());
        #[cfg(unix)]
        {
            let sym = out_dir.join("alias_sym.bak");
            std::os::unix::fs::symlink(dir.join("devices.conf"), &sym).unwrap();
            assert!(export_backup(&dir, &ds, "pw123", &sym).is_err());
            let hard = dir.join("alias_hard.bak");
            std::fs::hard_link(dir.join("devices.conf"), &hard).unwrap();
            assert!(export_backup(&dir, &ds, "pw123", &hard).is_err());
        }
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), orig_conf_bytes);

        // Falha de escrita/rename preserva arquivo existente e não deixa .tmp
        let existing = out_dir.join("as_dir.bak");
        std::fs::create_dir_all(&existing).unwrap();
        assert!(export_backup(&dir, &ds, "pw123", &existing).is_err());
        assert!(!std::fs::read_dir(&out_dir).unwrap().flatten().any(|e| e.file_name().to_string_lossy().ends_with(".tmp")));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let ro_dir = out_dir.join("ro_export");
            std::fs::create_dir_all(&ro_dir).unwrap();
            let keep = ro_dir.join("manter.bak");
            std::fs::write(&keep, b"CONTEUDO_ANTIGO").unwrap();
            std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
            assert!(export_backup(&dir, &ds, "pw123", &keep).is_err());
            std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert_eq!(std::fs::read(&keep).unwrap(), b"CONTEUDO_ANTIGO");
        }

        // Exportação válida grava BKP: legível
        let dest = out_dir.join("ok.bak");
        export_backup(&dir, &ds, "pw123", &dest).unwrap();
        let raw = std::fs::read_to_string(&dest).unwrap();
        assert!(raw.starts_with("BKP:"));
        assert_eq!(model::parse(&crypto::decrypt(&raw, "pw123").unwrap()).unwrap(), ds);

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&out_dir);
    }

    #[test]
    fn e08_diag_flag_por_abertura_descarta_retorno_tardio() {
        let mut st = S::default();
        let stop_a = Arc::new(AtomicBool::new(false));
        st.diag_stop = stop_a.clone();
        assert!(diag_is_active(&st, &stop_a, "diag"));
        // Fecha A e abre B
        st.diag_stop.store(true, SeqCst);
        let stop_b = Arc::new(AtomicBool::new(false));
        st.diag_stop = stop_b.clone();
        // Retorno tardio de A (linha e resumo) é descartado; B continua ativo
        assert!(!diag_is_active(&st, &stop_a, "diag"));
        assert!(diag_is_active(&st, &stop_b, "diag"));
        // Modal fechado também bloqueia atualização
        assert!(!diag_is_active(&st, &stop_b, "main"));
    }

    #[test]
    fn n02_mural_jpeg_invalido_preserva_ultima_foto_e_alerta_e_reabertura() {
        // PNG 1x1 válido mínimo para decodificação real via slint::Image::load_from_path
        const PNG_1X1: &[u8] = &[
            0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, b'I', b'H', b'D', b'R',
            0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
            0xde, 0x00, 0x00, 0x00, 0x0c, b'I', b'D', b'A', b'T', 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
            0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00, 0x00, b'I', b'E', b'N',
            b'D', 0xae, 0x42, 0x60, 0x82,
        ];
        let d_a = rtsp::private_dir().unwrap();
        let d_b = rtsp::private_dir().unwrap();
        let good_path = d_b.join("good.png");
        let bad_jpg = d_b.join("bad.jpg");
        std::fs::write(&good_path, PNG_1X1).unwrap();
        std::fs::write(&bad_jpg, b"corrompido-nao-e-jpeg").unwrap();

        let mut tile = WallTile {
            title: "Cam 1".into(),
            img: Default::default(),
            has_img: false,
            err: false,
            last_ok: "".into(),
        };
        // 1) Foto válida
        assert!(apply_wall_tile(&mut tile, true, &good_path, "12:00:00"));
        assert!(tile.has_img && !tile.err && tile.last_ok == "12:00:00");
        // 2) Arquivo não vazio mas JPEG inválido -> sinaliza err=true e mantém última foto/horário
        assert!(!apply_wall_tile(&mut tile, true, &bad_jpg, "12:01:00"));
        assert!(tile.err && tile.has_img && tile.last_ok == "12:00:00");
        // 3) Timeout/erro de snapshot mesmo apontando para arquivo válido -> err=true
        assert!(!apply_wall_tile(&mut tile, false, &good_path, "12:02:00"));
        assert!(tile.err && tile.last_ok == "12:00:00");
        // 4) Recuperação
        assert!(apply_wall_tile(&mut tile, true, &good_path, "12:03:00"));
        assert!(!tile.err && tile.last_ok == "12:03:00");

        // Reabertura rápida: callback antigo (stop_a) é descartado após abertura B (stop_b)
        let stop_a = Arc::new(AtomicBool::new(false));
        let stop_b = Arc::new(AtomicBool::new(false));
        stop_a.store(true, SeqCst);
        let st = S { wall_stop: stop_b.clone(), ..Default::default() };
        assert!(!wall_is_active(&st, &stop_a, "wall"));
        assert!(wall_is_active(&st, &stop_b, "wall"));

        std::fs::remove_dir_all(&d_a).unwrap();
        assert!(good_path.exists());
        let _ = std::fs::remove_dir_all(&d_b);
    }

    #[test]
    fn e10_filtro_oculto_impede_exclusao_e_confirma_identidade() {
        let dir = rtsp::private_dir().unwrap();
        let d1 = dev("Portao", "10.0.0.1", 4);
        let d2 = dev("Garagem", "10.0.0.2", 4);
        save(&dir, &[d1.clone(), d2.clone()], "pw").unwrap();
        let mut st = S {
            conf: dir.clone(),
            devices: vec![d1.clone(), d2.clone()],
            pw: "pw".into(),
            ..Default::default()
        };

        // Alvo oculto pelo filtro é recusado
        assert!(request_delete_target(&mut st, 0, "Gar").is_err());
        assert!(st.pending_delete.is_none());

        // Seleciona alvo visível, depois muda filtro para ocultá-lo -> confirm_delete aborta
        request_delete_target(&mut st, 1, "Gar").unwrap();
        assert!(confirm_delete(&mut st, "Por").is_err());
        assert_eq!(st.devices.len(), 2);

        // Seleciona alvo visível, depois altera lista antes de confirmar -> confirm_delete aborta
        request_delete_target(&mut st, 1, "Gar").unwrap();
        st.devices[1] = dev("Garagem Nova", "10.0.0.9", 4);
        assert!(confirm_delete(&mut st, "Gar").is_err());
        assert_eq!(st.devices.len(), 2);

        // Confirmação válida exclui apenas o alvo visível
        request_delete_target(&mut st, 1, "Gar").unwrap();
        let removed = confirm_delete(&mut st, "Gar").unwrap();
        assert_eq!(removed.name, "Garagem Nova");
        assert_eq!(st.devices, vec![d1]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn thumbs_reinicio_apos_salvar_e_descarte_revisao_antiga() {
        let dir = rtsp::private_dir().unwrap();
        let d1 = dev("Cam1", "10.0.0.1", 4);
        save(&dir, &[d1.clone()], "pw").unwrap();
        let sh = Arc::new(Mutex::new(S {
            conf: dir.clone(),
            devices: vec![d1.clone()],
            pw: "pw".into(),
            ..Default::default()
        }));

        // Captura inicial em rev=0, mas altera rev antes do snapshot terminar -> descartado
        let tdir0 = rtsp::private_dir().unwrap();
        capture_thumbs_with(
            &sh,
            tdir0.clone(),
            |_| true,
            |_d, p| {
                std::fs::write(p, b"old").unwrap();
                let mut s = sh.lock().unwrap();
                s.editing = Some(0);
                apply_save_form(&mut s, dev("Cam1 Editada", "10.0.0.1", 4)).unwrap();
                true
            },
            || true,
        );
        {
            let s = sh.lock().unwrap();
            assert!(s.thumbs.is_empty(), "miniatura de revisão antiga deve ser descartada");
            assert!(s.need_thumbs, "após salvar edição, captura de miniaturas deve ser reagendada");
        }

        // Nova captura na revisão atual popula miniaturas e limpa need_thumbs
        let tdir1 = rtsp::private_dir().unwrap();
        capture_thumbs_with(
            &sh,
            tdir1.clone(),
            |_| true,
            |_d, p| {
                std::fs::write(p, b"new").unwrap();
                true
            },
            || true,
        );
        {
            let s = sh.lock().unwrap();
            assert!(s.thumbs.contains_key("Cam1 Editada"));
            assert!(!s.need_thumbs);
        }
        let _ = std::fs::remove_dir_all(&tdir0);
        let _ = std::fs::remove_dir_all(&tdir1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn e05_e06_e07_ptz_fila_destino_correto_e_repeticao_stop() {
        assert!(confirmed_profile(&dev("DVR", "10.0.0.1", 8), 5).is_none());

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let reqs = Arc::new(Mutex::new(Vec::<String>::new()));
        let reqs_c = reqs.clone();
        let h = std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut s = stream;
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let mut hdr_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = s.read(&mut buf).unwrap_or(0);
                    if n == 0 { break; }
                    raw.extend_from_slice(&buf[..n]);
                    if hdr_end.is_none()
                        && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        hdr_end = Some(pos + 4);
                        for line in String::from_utf8_lossy(&raw[..pos + 4]).lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = hdr_end && raw.len() >= end + content_len { break; }
                }
                let req = String::from_utf8_lossy(&raw).into_owned();
                reqs_c.lock().unwrap().push(req.clone());
                let body = if req.contains("GetSystemDateAndTime") {
                    "<UTCDateTime><Time><Hour>12</Hour><Minute>0</Minute><Second>0</Second></Time><Date><Year>2026</Year><Month>12</Month><Day>27</Day></Date></UTCDateTime>".to_string()
                } else if req.contains("GetCapabilities") {
                    format!("<tt:Media><tt:XAddr>http://127.0.0.1:{port}/m</tt:XAddr></tt:Media><tt:PTZ><tt:XAddr>http://127.0.0.1:{port}/z</tt:XAddr></tt:PTZ>")
                } else if req.contains("GetProfiles") {
                    r#"<trt:Profiles token="profA"><tt:PTZConfiguration token="cA"/></trt:Profiles><trt:Profiles token="profB"><tt:PTZConfiguration token="cB"/></trt:Profiles>"#.to_string()
                } else if req.contains("GetNodes") {
                    "<tptz:Node/>".to_string()
                } else if req.contains("Shutdown") {
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    break;
                } else {
                    "<ok/>".to_string()
                };
                let (status, b) = if req.contains("<Stop ") && req.contains("profA") {
                    ("500 Internal Server Error", "err".to_string())
                } else {
                    ("200 OK", body)
                };
                let resp = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}", b.len());
                let _ = s.write_all(resp.as_bytes());
            }
        });

        let mut a = onvif::Ptz::new_with_port("127.0.0.1", port, "u", "p");
        a.connect("profA").unwrap();
        assert_eq!(a.host(), "127.0.0.1");
        let mut b = onvif::Ptz::new_with_port("127.0.0.1", port, "u", "p");
        b.connect("profB").unwrap();
        assert_eq!(b.host(), "127.0.0.1");
        let arc_a = Arc::new(a);
        let arc_b = Arc::new(b);
        let errs = Arc::new(Mutex::new(Vec::<String>::new()));

        // A move e A stop ficam na fila mesmo se B abrir entre mover e parar A
        ptz_send_with_flag(arc_a.clone(), Some((0.5, 0.0, 0.0)), None, {
            let errs_c = errs.clone();
            move |e| errs_c.lock().unwrap().push(e)
        });
        ptz_send_with_flag(arc_a.clone(), None, None, {
            let errs_c2 = errs.clone();
            move |e| errs_c2.lock().unwrap().push(e)
        });
        ptz_send_with_flag(arc_b, Some((-0.5, 0.0, 0.0)), None, {
            let errs_c3 = errs.clone();
            move |e| errs_c3.lock().unwrap().push(e)
        });
        ptz_flush();

        // Teste da corrida entre repetição de movimento e Stop: nunca envia Move após Stop
        let mut c_ok = onvif::Ptz::new_with_port("127.0.0.1", port, "u", "p");
        c_ok.connect("profB").unwrap();
        let arc_c = Arc::new(c_ok);
        let before_race = reqs.lock().unwrap().len();
        for _ in 0..20 {
            let flag = Arc::new(AtomicBool::new(false));
            let sh_r = Arc::new(Mutex::new(S {
                ptz: Some(arc_c.clone()),
                ptz_gen: 1,
                ptz_move_stop: Some(flag.clone()),
                ..Default::default()
            }));
            let sh_t1 = sh_r.clone();
            let arc_t1 = arc_c.clone();
            let flag_t1 = flag.clone();
            let t1 = std::thread::spawn(move || {
                for _ in 0..25 {
                    if !enqueue_ptz_move_if_active_with(&sh_t1, &arc_t1, 1, &flag_t1, (0.5, 0.0, 0.0), |_| {}) {
                        break;
                    }
                    std::thread::yield_now();
                }
            });
            std::thread::yield_now();
            {
                let mut s = sh_r.lock().unwrap();
                cancel_ptz_move(&mut s);
                ptz_send_with_flag(arc_c.clone(), None, None, |_| {});
            }
            t1.join().unwrap();
            ptz_flush();
            let slice = &reqs.lock().unwrap()[before_race..];
            let last_ptz = slice.iter().rfind(|r| r.contains("ContinuousMove") || r.contains("<Stop "));
            assert!(last_ptz.is_some_and(|r| r.contains("<Stop ")), "último comando não foi Stop: {last_ptz:?}");
        }

        let _ = ureq::post(&format!("http://127.0.0.1:{port}/m")).send("Shutdown");
        h.join().unwrap();

        let log = reqs.lock().unwrap();
        // A Stop falhou 3x (repetição limitada) e avisou
        assert_eq!(log.iter().filter(|r| r.contains("<Stop ") && r.contains("profA")).count(), 3);
        assert!(errs.lock().unwrap().iter().any(|e| e.contains("Falha ao parar PTZ")));
        // B recebeu apenas seu próprio move em profB
        assert!(log.iter().any(|r| r.contains("ContinuousMove") && r.contains("profB")));
    }

    #[test]
    fn e28_data_extrema_nao_entra_em_panico() {
        let start = chrono::NaiveDateTime::MAX;
        let res = chrono::Duration::try_minutes(10).and_then(|dt| start.checked_add_signed(dt));
        assert!(res.is_none());
    }

    #[test]
    fn m04_enter_em_campos_e_confirmacoes_slint() {
        struct TestPlatform;
        impl slint::platform::Platform for TestPlatform {
            fn create_window_adapter(
                &self,
            ) -> Result<std::rc::Rc<dyn slint::platform::WindowAdapter>, slint::PlatformError> {
                Ok(slint::platform::software_renderer::MinimalSoftwareWindow::new(
                    slint::platform::software_renderer::RepaintBufferType::ReusedBuffer,
                ))
            }
        }
        let _ = slint::platform::set_platform(Box::new(TestPlatform));

        let send_enter = |ui: &MainWindow| {
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyPressed {
                text: slint::platform::Key::Return.into(),
            });
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyReleased {
                text: slint::platform::Key::Return.into(),
            });
        };
        let send_tab = |ui: &MainWindow| {
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyPressed {
                text: slint::platform::Key::Tab.into(),
            });
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyReleased {
                text: slint::platform::Key::Tab.into(),
            });
        };

        let ui = MainWindow::new().unwrap();
        ui.window().set_size(slint::PhysicalSize::new(1180, 720));

        let logins = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let prompts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let playbacks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let deletes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let imports = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        {
            let c = logins.clone();
            let ui_w = ui.as_weak();
            ui.on_login(move |a, b| {
                c.fetch_add(1, SeqCst);
                if let Some(u) = ui_w.upgrade() && a != b {
                    u.set_login_err("As senhas não conferem".into());
                }
            });
        }
        {
            let c = saves.clone();
            ui.on_save_form(move || { c.fetch_add(1, SeqCst); });
        }
        {
            let c = prompts.clone();
            ui.on_prompt_ok(move || { c.fetch_add(1, SeqCst); });
        }
        {
            let c = playbacks.clone();
            ui.on_do_playback(move |dl| {
                assert!(!dl, "Enter no playback deve chamar do-playback(false)");
                c.fetch_add(1, SeqCst);
            });
        }
        {
            let c = deletes.clone();
            ui.on_delete_ok(move || { c.fetch_add(1, SeqCst); });
        }
        {
            let c = imports.clone();
            ui.on_import_ok(move || { c.fetch_add(1, SeqCst); });
        }
        {
            let c = opens.clone();
            ui.on_open_device(move || { c.fetch_add(1, SeqCst); });
        }

        // 1) Login: Tab foca campo de senha, Return aciona login 1 vez e valida erro de senha
        ui.set_page("login".into());
        ui.set_first_use(true);
        ui.set_lg_a("1234".into());
        ui.set_lg_b("9999".into());
        slint::platform::update_timers_and_animations();
        send_tab(&ui);
        send_tab(&ui);
        send_enter(&ui);
        assert_eq!(logins.load(SeqCst), 1);
        assert_eq!(ui.get_login_err(), "As senhas não conferem");
        assert_eq!(ui.get_page(), "login");

        ui.set_first_use(false);
        ui.set_login_err("".into());
        slint::platform::update_timers_and_animations();
        send_tab(&ui);
        send_enter(&ui);
        assert_eq!(logins.load(SeqCst), 2);

        // 2) Formulário: Tab foca campo NOME, Return aciona save-form 1 vez sem abrir dispositivo
        ui.set_page("main".into());
        ui.set_sel(0);
        ui.set_modal("form".into());
        slint::platform::update_timers_and_animations();
        send_tab(&ui);
        send_enter(&ui);
        assert_eq!(saves.load(SeqCst), 1);
        assert_eq!(opens.load(SeqCst), 0);

        // 3) Prompt: Tab foca campo, Return aciona prompt-ok 1 vez
        ui.set_modal("prompt".into());
        slint::platform::update_timers_and_animations();
        send_tab(&ui);
        send_enter(&ui);
        assert_eq!(prompts.load(SeqCst), 1);

        // 4) Playback: Tab foca campo, Return aciona do-playback(false) 1 vez
        ui.set_modal("playback".into());
        slint::platform::update_timers_and_animations();
        send_tab(&ui);
        send_enter(&ui);
        assert_eq!(playbacks.load(SeqCst), 1);

        // 5) Modais destrutivos (confirm e import_confirm): Enter NÃO confirma exclusão nem importação
        ui.set_modal("confirm".into());
        slint::platform::update_timers_and_animations();
        send_enter(&ui);
        assert_eq!(deletes.load(SeqCst), 0);

        ui.set_modal("import_confirm".into());
        slint::platform::update_timers_and_animations();
        send_enter(&ui);
        assert_eq!(imports.load(SeqCst), 0);

        // 6) Filtro focado: Enter não abre dispositivo; sem modal e sem foco no filtro, Enter abre
        ui.set_modal("".into());
        ui.set_sel(0);
        slint::platform::update_timers_and_animations();
        send_tab(&ui);
        send_enter(&ui);
        assert_eq!(opens.load(SeqCst), 0);

        ui.set_modal("confirm".into());
        slint::platform::update_timers_and_animations();
        ui.set_modal("".into());
        slint::platform::update_timers_and_animations();
        send_enter(&ui);
        assert_eq!(opens.load(SeqCst), 1);
    }
}
