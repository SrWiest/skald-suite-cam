#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

mod crypto;
mod model;
mod names;
mod onvif;
mod player;
mod proc;
mod rtsp;

use model::Device;
use slint::{Model, ModelRc, VecModel, Weak};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs::{File, OpenOptions},
    io::Write,
    net::{TcpStream, ToSocketAddrs},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
        mpsc, Arc, Condvar, Mutex,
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
    legacy_titles_cache: Option<PathBuf>,
    status: HashMap<String, (String, i32)>,
    editing: Option<usize>,
    chans: Vec<(usize, u32)>, // mosaico: (índice do dispositivo, canal)
    mosaic_keys: Vec<(DevNameKey, String, u32)>,
    msel: Vec<bool>,
    dev_names: HashMap<DevNameKey, Result<BTreeMap<u32, String>, String>>,
    dev_names_busy: HashSet<DevNameKey>,
    view_dev_key: Option<DevNameKey>,
    wall_stop: Arc<AtomicBool>,
    wall_threads: Vec<JoinHandle<()>>,
    diag_stop: Arc<AtomicBool>,
    ptz: Option<Arc<onvif::Ptz>>,
    ptz_gen: u64,
    ptz_refused: bool, // senha recusada no ONVIF: trocar de canal não repete (bloqueio por tentativas)
    ptz_move_stop: Option<Arc<AtomicBool>>,
    prompt: String,
    import_path: Option<PathBuf>,
    pending_import: Option<Vec<Device>>,
    pending_delete: Option<(usize, Device)>,
    thumbs: HashMap<String, PathBuf>,
    thumbs_dir: Option<PathBuf>,
    rev: u64,
    player_dev: String,
    player_dev_key: Option<DevNameKey>,
    blocked: bool,
    legacy_unencrypted: bool,
    legacy_plain_path: Option<PathBuf>,
    monitor_started: bool,
    need_thumbs: bool,
    video_open: bool,
    ext_video_open: usize,
    closing: bool,
    dl_stop: Option<Arc<AtomicBool>>,
    _lock: Option<File>,
}
const MIN_PASS_LEN: usize = 8;
const BEFORE_IMPORT_PREFIX: &str = "devices.conf.before-import-";
const BEFORE_IMPORT_SUFFIX: &str = ".bak";
const TITLES_MIGRATED_MARKER: &str = ".titles-migrated";
const LEGACY_ORIGIN_FILE: &str = ".legado-origem";
type DevNameKey = (String, String, String, String);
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
        let _ = rx.recv_timeout(Duration::from_secs(2));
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

fn toast_for_then(
    w: &Weak<MainWindow>,
    msg: impl Into<String>,
    secs: u64,
    on_done: Option<Box<dyn FnOnce() + Send>>,
) {
    let msg = msg.into();
    let gid = TOAST_GEN.fetch_add(1, SeqCst) + 1;
    let _ = w.upgrade_in_event_loop(move |ui| { ui.set_toast(msg.into()); ui.set_toast_on(true); });
    let w = w.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(secs));
        if TOAST_GEN.load(SeqCst) == gid {
            let _ = w.upgrade_in_event_loop(move |ui| {
                if TOAST_GEN.load(SeqCst) == gid {
                    ui.set_toast_on(false);
                    if let Some(f) = on_done {
                        f();
                    }
                }
            });
        }
    });
}

fn toast_for(w: &Weak<MainWindow>, msg: impl Into<String>, secs: u64) {
    toast_for_then(w, msg, secs, None);
}

fn show_legacy_notice(w: &Weak<MainWindow>, conf: PathBuf, msg: impl Into<String>) {
    toast_for_then(w, msg, 8, Some(Box::new(move || remove_legacy_origin(&conf))));
}

fn toast(w: &Weak<MainWindow>, msg: impl Into<String>) {
    toast_for(w, msg, 3);
}

fn channels(d: &Device) -> u32 { if d.typ == "cam" { 1 } else { d.max.max(1) } }

#[cfg(any(windows, test))]
fn is_windows_reserved_stem(s: &str) -> bool {
    let stem = s.trim().split('.').next().unwrap_or("").trim_end_matches(' ');
    let up = stem.to_ascii_uppercase();
    matches!(
        up.as_str(),
        "CON" | "PRN" | "AUX" | "NUL"
            | "COM1" | "COM2" | "COM3" | "COM4" | "COM5" | "COM6" | "COM7" | "COM8" | "COM9"
            | "LPT1" | "LPT2" | "LPT3" | "LPT4" | "LPT5" | "LPT6" | "LPT7" | "LPT8" | "LPT9"
    )
}

#[cfg(windows)]
fn is_reserved_device_name(base: &Path, d: &Device) -> bool {
    let tp_stem = rtsp::titles_path(base, d)
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    is_windows_reserved_stem(&d.name) || is_windows_reserved_stem(&tp_stem)
}

fn name_key(name: &str) -> String {
    let t = name.trim();
    #[cfg(windows)]
    { t.to_lowercase() }
    #[cfg(not(windows))]
    { t.to_string() }
}

fn titles_key(base: &Path, d: &Device) -> String {
    let p = rtsp::titles_path(base, d).to_string_lossy().into_owned();
    #[cfg(windows)]
    { p.to_lowercase() }
    #[cfg(not(windows))]
    { p }
}

fn same_titles_path(a: &Device, b: &Device) -> bool {
    let base = Path::new(".");
    titles_key(base, a) == titles_key(base, b)
}

fn check_names(ds: &[Device]) -> Result<(), String> {
    let mut seen_lit: HashMap<String, usize> = HashMap::new();
    let mut seen_path: HashMap<String, usize> = HashMap::new();
    let base = Path::new(".");
    for (idx, d) in ds.iter().enumerate() {
        let item = idx + 1;
        #[cfg(windows)]
        if is_reserved_device_name(base, d) {
            return Err(format!("item {item}: nome reservado do Windows"));
        }
        let lit = name_key(&d.name);
        if let Some(&prev) = seen_lit.get(&lit) {
            return Err(format!("itens {prev} e {item}: nome duplicado"));
        }
        seen_lit.insert(lit, item);
        let tp = titles_key(base, d);
        if let Some(&prev) = seen_path.get(&tp) {
            return Err(format!("itens {prev} e {item}: conflito de arquivo de títulos"));
        }
        seen_path.insert(tp, item);
    }
    Ok(())
}

pub(crate) fn conflict_indices(ds: &[Device]) -> std::collections::BTreeSet<usize> {
    let mut by_lit: HashMap<String, Vec<usize>> = HashMap::new();
    let mut by_path: HashMap<String, Vec<usize>> = HashMap::new();
    let mut out = std::collections::BTreeSet::new();
    let base = Path::new(".");
    for (i, d) in ds.iter().enumerate() {
        #[cfg(windows)]
        if is_reserved_device_name(base, d) {
            out.insert(i);
        }
        by_lit.entry(name_key(&d.name)).or_default().push(i);
        by_path.entry(titles_key(base, d)).or_default().push(i);
    }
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

pub(crate) fn is_hard_link_unsupported(e: &std::io::Error) -> bool {
    if matches!(e.kind(), std::io::ErrorKind::Unsupported | std::io::ErrorKind::CrossesDevices) {
        return true;
    }
    #[cfg(unix)]
    if matches!(e.raw_os_error(), Some(1 | 18 | 22 | 38 | 95)) {
        return true;
    }
    #[cfg(windows)]
    if matches!(e.raw_os_error(), Some(1 | 5 | 50 | 87)) {
        return true;
    }
    false
}

#[cfg(target_os = "linux")]
pub(crate) fn rename_noreplace(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::ffi::{c_char, c_int, c_uint, CString};
    use std::os::unix::ffi::OsStrExt;

    const AT_FDCWD: c_int = -100;
    const RENAME_NOREPLACE: c_uint = 1;

    unsafe extern "C" {
        fn renameat2(
            olddirfd: c_int,
            oldpath: *const c_char,
            newdirfd: c_int,
            newpath: *const c_char,
            flags: c_uint,
        ) -> c_int;
    }

    let c_src = CString::new(src.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "caminho contém byte NUL"))?;
    let c_dst = CString::new(dst.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "caminho contém byte NUL"))?;

    // SAFETY: c_src e c_dst são CString válidas terminadas em NUL e permanecem vivas durante toda a chamada.
    let rc = unsafe { renameat2(AT_FDCWD, c_src.as_ptr(), AT_FDCWD, c_dst.as_ptr(), RENAME_NOREPLACE) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn copy_exclusive_bytes_no_replace_with(
    bytes: &[u8],
    dst: &Path,
    dir: &Path,
    link_fn: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<bool, String> {
    let tmp = write_exclusive_file(dir, ".mig-", ".tmp", bytes)?;
    match link_fn(&tmp, dst) {
        Ok(()) => {
            let _ = std::fs::remove_file(&tmp);
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = std::fs::remove_file(&tmp);
            Ok(false)
        }
        Err(e) if is_hard_link_unsupported(&e) => {
            #[cfg(target_os = "linux")]
            {
                match rename_noreplace(&tmp, dst) {
                    Ok(()) => Ok(true),
                    Err(re) if re.kind() == std::io::ErrorKind::AlreadyExists => {
                        let _ = std::fs::remove_file(&tmp);
                        Ok(false)
                    }
                    Err(re) => {
                        let _ = std::fs::remove_file(&tmp);
                        Err(format!("erro ao concluir migração sem sobrescrever: {re}"))
                    }
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                // shortcut: fora do Linux não há renameat2(RENAME_NOREPLACE); janela TOCTOU entre symlink_metadata e rename aceita pois só este app (sob lock) cria o destino
                match std::fs::symlink_metadata(dst) {
                    Ok(_) => {
                        let _ = std::fs::remove_file(&tmp);
                        Ok(false)
                    }
                    Err(me) if me.kind() == std::io::ErrorKind::NotFound => {
                        if let Err(re) = std::fs::rename(&tmp, dst) {
                            let _ = std::fs::remove_file(&tmp);
                            return Err(format!("erro ao concluir migração: {re}"));
                        }
                        Ok(true)
                    }
                    Err(me) => {
                        let _ = std::fs::remove_file(&tmp);
                        Err(format!("erro ao concluir migração: {me}"))
                    }
                }
            }
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            Err(format!("erro ao concluir migração: {e}"))
        }
    }
}

fn copy_exclusive_no_replace(src: &Path, dst: &Path, dir: &Path) -> Result<bool, String> {
    let bytes = std::fs::read(src).map_err(|e| format!("erro ao ler origem da migração: {e}"))?;
    copy_exclusive_bytes_no_replace_with(&bytes, dst, dir, |a, b| std::fs::hard_link(a, b))
}

fn encode_partial_name(name: &std::ffi::OsStr) -> String {
    use std::fmt::Write;
    fn push_escaped_char(out: &mut String, c: char) {
        match c {
            '%' | '\n' | '\r' | '\0' => {
                let _ = write!(out, "%{:02X}", c as u8);
            }
            _ => out.push(c),
        }
    }
    let mut out = String::new();
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        for chunk in name.as_bytes().utf8_chunks() {
            for c in chunk.valid().chars() {
                push_escaped_char(&mut out, c);
            }
            for &b in chunk.invalid() {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        for res in std::char::decode_utf16(name.encode_wide()) {
            match res {
                Ok(c) => push_escaped_char(&mut out, c),
                Err(e) => {
                    let _ = write!(out, "%u{:04X}", e.unpaired_surrogate());
                }
            }
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        for c in name.to_string_lossy().chars() {
            push_escaped_char(&mut out, c);
        }
    }
    out
}

fn read_partial_migrated(path: &Path) -> Result<std::collections::BTreeSet<String>, String> {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(std::collections::BTreeSet::new()),
        Err(e) => return Err(format!("erro ao ler progresso da migração: {e}")),
    };
    Ok(text
        .lines()
        .map(|l| l.trim_end_matches('\r'))
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect())
}

fn write_partial_migrated(conf: &Path, path: &Path, done: &std::collections::BTreeSet<String>) -> Result<(), String> {
    let mut buf = String::new();
    for name in done {
        buf.push_str(name);
        buf.push('\n');
    }
    let tmp = write_exclusive_file(conf, ".titles-migrated-parcial.", ".tmp", buf.as_bytes())
        .map_err(|e| format!("erro ao salvar progresso da migração: {e}"))?;
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("erro ao salvar progresso da migração: {e}"));
    }
    Ok(())
}

fn migrate_titles(conf: &Path, old: &Path) -> Result<(), String> {
    let marker = conf.join(TITLES_MIGRATED_MARKER);
    if std::fs::symlink_metadata(&marker).is_ok() {
        return Ok(());
    }
    let partial = conf.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));
    let Ok(entries) = std::fs::read_dir(old) else {
        return Ok(());
    };
    let mut done = read_partial_migrated(&partial)?;
    let mut dirty = false;
    let mut all_ok = true;
    for entry in entries {
        let Ok(e) = entry else {
            all_ok = false;
            continue;
        };
        let p = e.path();
        if !p.extension().is_some_and(|x| x == "titles") {
            continue;
        }
        let key = encode_partial_name(&e.file_name());
        if done.contains(&key) {
            continue;
        }
        match std::fs::metadata(&p) {
            Ok(m) if !m.is_file() => continue,
            Ok(_) => {}
            Err(_) => {
                all_ok = false;
                continue;
            }
        }
        let t = conf.join(e.file_name());
        let existed = match ensure_not_dangling_or_dir(&t, "arquivo de títulos") {
            Ok(v) => v,
            Err(err) => {
                if dirty {
                    let _ = write_partial_migrated(conf, &partial, &done);
                }
                return Err(err);
            }
        };
        if existed || copy_exclusive_no_replace(&p, &t, conf).is_ok() {
            if done.insert(key) {
                dirty = true;
            }
        } else {
            all_ok = false;
        }
    }
    if all_ok {
        if let Err(e) = copy_exclusive_bytes_no_replace_with(b"1\n", &marker, conf, |a, b| std::fs::hard_link(a, b)) {
            if dirty {
                write_partial_migrated(conf, &partial, &done)
                    .map_err(|pe| format!("erro ao concluir migração de títulos ({e}); {pe}"))?;
            }
        } else {
            let _ = std::fs::remove_file(&partial);
        }
    } else if dirty {
        write_partial_migrated(conf, &partial, &done)?;
    }
    Ok(())
}

#[cfg(unix)]
fn path_to_record_bytes(p: &Path) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt;
    p.as_os_str().as_bytes().to_vec()
}

#[cfg(windows)]
fn path_to_record_bytes(p: &Path) -> Vec<u8> {
    use std::os::windows::ffi::OsStrExt;
    let mut out = Vec::new();
    for u in p.as_os_str().encode_wide() {
        out.extend_from_slice(&u.to_le_bytes());
    }
    out
}

#[cfg(not(any(unix, windows)))]
fn path_to_record_bytes(p: &Path) -> Vec<u8> {
    p.to_string_lossy().into_owned().into_bytes()
}

#[cfg(unix)]
fn path_from_record_bytes(bytes: Vec<u8>) -> Result<PathBuf, String> {
    use std::os::unix::ffi::OsStringExt;
    if bytes.is_empty() {
        return Err("registro de origem do legado está vazio".into());
    }
    Ok(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
}

#[cfg(windows)]
fn path_from_record_bytes(bytes: Vec<u8>) -> Result<PathBuf, String> {
    use std::os::windows::ffi::OsStringExt;
    if bytes.is_empty() || !bytes.len().is_multiple_of(2) {
        return Err("registro de origem do legado corrompido".into());
    }
    let wide: Vec<u16> = bytes.chunks_exact(2).map(|c| u16::from_le_bytes([c[0], c[1]])).collect();
    Ok(PathBuf::from(std::ffi::OsString::from_wide(&wide)))
}

#[cfg(not(any(unix, windows)))]
fn path_from_record_bytes(bytes: Vec<u8>) -> Result<PathBuf, String> {
    if bytes.is_empty() {
        return Err("registro de origem do legado está vazio".into());
    }
    let s = String::from_utf8(bytes).map_err(|_| "registro de origem do legado inválido".to_string())?;
    Ok(PathBuf::from(s))
}

fn write_legacy_origin(conf: &Path, origin: &Path) -> Result<(), String> {
    let data = path_to_record_bytes(origin);
    let tmp = write_exclusive_file(conf, ".legado-origem.", ".tmp", &data)
        .map_err(|e| format!("erro ao registrar origem do legado: {e}"))?;
    let dst = conf.join(LEGACY_ORIGIN_FILE);
    if let Err(e) = std::fs::rename(&tmp, &dst) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("erro ao registrar origem do legado: {e}"));
    }
    Ok(())
}

fn read_legacy_origin(conf: &Path) -> Result<Option<PathBuf>, String> {
    let p = conf.join(LEGACY_ORIGIN_FILE);
    if !ensure_not_dangling_or_dir(&p, "registro de origem do legado")? {
        return Ok(None);
    }
    let bytes = std::fs::read(&p).map_err(|e| format!("erro ao ler origem do legado: {e}"))?;
    Ok(Some(path_from_record_bytes(bytes)?))
}

fn remove_legacy_origin(conf: &Path) {
    let _ = std::fs::remove_file(conf.join(LEGACY_ORIGIN_FILE));
}

fn resolve_legacy_plain_path(conf: &Path, kind: &ConfKind, cwd_legacy: &Path) -> Result<Option<PathBuf>, String> {
    if matches!(kind, ConfKind::Legacy(_)) {
        let dst_path = conf.join("devices.conf");
        let meta = std::fs::symlink_metadata(&dst_path)
            .map_err(|e| format!("erro ao verificar devices.conf: {e}"))?;
        if meta.file_type().is_symlink() {
            let target = std::fs::canonicalize(&dst_path)
                .map_err(|e| format!("erro ao resolver link de devices.conf: {e}"))?;
            write_legacy_origin(conf, &target)?;
            return Ok(Some(target));
        }
    }
    if let Some(origin) = read_legacy_origin(conf)? {
        return match std::fs::metadata(&origin) {
            Ok(_) => Ok(Some(origin)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                remove_legacy_origin(conf);
                Ok(None)
            }
            Err(_) => Ok(Some(origin)),
        };
    }
    if matches!(kind, ConfKind::Legacy(_)) && cwd_legacy.is_file() {
        let leg = std::fs::canonicalize(cwd_legacy).unwrap_or_else(|_| cwd_legacy.to_path_buf());
        let dst_path = conf.join("devices.conf");
        let dst = std::fs::canonicalize(&dst_path).unwrap_or_else(|_| dst_path.clone());
        if leg != dst
            && let (Ok(leg_bytes), Ok(dst_bytes)) = (std::fs::read(&leg), std::fs::read(&dst_path))
            && leg_bytes == dst_bytes
        {
            write_legacy_origin(conf, &leg)?;
            return Ok(Some(leg));
        }
    }
    Ok(None)
}

fn take_legacy_notice(s: &mut S) -> Option<PathBuf> {
    let path = s.legacy_plain_path.take()?;
    match std::fs::metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            remove_legacy_origin(&s.conf);
            None
        }
        _ => Some(path),
    }
}

fn is_titles_migration_pending(conf: &Path, cache_old: &Path, dev: &Device) -> Result<bool, String> {
    let conf_path = rtsp::titles_path(conf, dev);
    match std::fs::symlink_metadata(&conf_path) {
        Ok(m) if m.is_file() || m.file_type().is_symlink() => return Ok(false),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("erro ao verificar arquivo de títulos: {e}")),
    }
    let marker = conf.join(TITLES_MIGRATED_MARKER);
    match std::fs::symlink_metadata(&marker) {
        Ok(_) => return Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("erro ao verificar migração de títulos: {e}")),
    }
    let Some(fname) = conf_path.file_name() else {
        return Ok(false);
    };
    let partial_path = conf.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));
    let done = read_partial_migrated(&partial_path)?;
    if done.contains(&encode_partial_name(fname)) {
        return Ok(false);
    }
    let cache_old_path = cache_old.join(fname);
    match std::fs::symlink_metadata(&cache_old_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Ok(_) | Err(_) => Ok(true),
    }
}

fn check_rename_titles_migration(
    conf: &Path,
    cache_old: &Path,
    old_dev: &Device,
    cand: &[Device],
) -> Result<(), String> {
    if cand.iter().any(|r| is_same_titles_target(conf, r, old_dev)) {
        return Ok(());
    }
    if is_titles_migration_pending(conf, cache_old, old_dev)? {
        return Err(format!(
            "Não é possível renomear antes de concluir a migração de títulos em {}. Corrija o acesso à pasta antiga (ou remova-a) e reabra o programa.",
            cache_old.display()
        ));
    }
    Ok(())
}

struct PartialTitlesGuard {
    partial_path: PathBuf,
    prev_existed: bool,
    prev_done: std::collections::BTreeSet<String>,
}

fn record_dropped_titles_for_migration(
    conf: &Path,
    dropped: &[&Device],
    remaining: &[Device],
) -> Result<Option<PartialTitlesGuard>, String> {
    let marker = conf.join(TITLES_MIGRATED_MARKER);
    match std::fs::symlink_metadata(&marker) {
        Ok(_) => return Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("erro ao verificar migração de títulos: {e}")),
    }
    let mut keys = Vec::new();
    for d in dropped {
        if remaining.iter().any(|r| is_same_titles_target(conf, r, d)) {
            continue;
        }
        let path = rtsp::titles_path(conf, d);
        if let Some(fname) = path.file_name() {
            keys.push(encode_partial_name(fname));
        }
    }
    if keys.is_empty() {
        return Ok(None);
    }
    let partial_path = conf.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));
    let prev_existed = match std::fs::symlink_metadata(&partial_path) {
        Ok(_) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(format!("erro ao verificar progresso da migração: {e}")),
    };
    let prev_done = read_partial_migrated(&partial_path)?;
    let mut next_done = prev_done.clone();
    let mut changed = false;
    for k in keys {
        if next_done.insert(k) {
            changed = true;
        }
    }
    if !changed {
        return Ok(None);
    }
    write_partial_migrated(conf, &partial_path, &next_done)?;
    Ok(Some(PartialTitlesGuard {
        partial_path,
        prev_existed,
        prev_done,
    }))
}

fn rollback_dropped_titles(conf: &Path, guard: PartialTitlesGuard) -> Result<(), String> {
    if guard.prev_existed {
        write_partial_migrated(conf, &guard.partial_path, &guard.prev_done)
    } else {
        match std::fs::remove_file(&guard.partial_path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!("erro ao remover progresso da migração: {e}")),
        }
    }
}

pub(crate) fn migrate_from(conf: &Path, legacy_src: &Path, cache_old: Option<&Path>) -> Result<Option<PathBuf>, String> {
    if let Some(old) = cache_old {
        migrate_titles(conf, old)?;
    }
    let dst = conf.join("devices.conf");
    let mut migrated_legacy = None;
    if !ensure_not_dangling_or_dir(&dst, "devices.conf")?
        && ensure_not_dangling_or_dir(legacy_src, "cadastro legado")?
    {
        let bytes = std::fs::read(legacy_src)
            .map_err(|e| format!("erro ao ler origem da migração: {e}"))?;
        let text = std::str::from_utf8(&bytes).map_err(|_| {
            format!(
                "cadastro legado ({}) não está em UTF-8. Converta o arquivo para UTF-8 (por exemplo, salvando em UTF-8 no editor de texto ou usando iconv) e tente novamente.",
                legacy_src.display()
            )
        })?;
        if !crypto::is_valid_envelope(text) {
            let origin = std::fs::canonicalize(legacy_src).unwrap_or_else(|_| legacy_src.to_path_buf());
            write_legacy_origin(conf, &origin)?;
            match copy_exclusive_bytes_no_replace_with(&bytes, &dst, conf, |a, b| std::fs::hard_link(a, b)) {
                Ok(true) => {
                    migrated_legacy = Some(origin);
                }
                Ok(false) => {
                    remove_legacy_origin(conf);
                }
                Err(e) => {
                    remove_legacy_origin(conf);
                    return Err(e);
                }
            }
        } else {
            copy_exclusive_bytes_no_replace_with(&bytes, &dst, conf, |a, b| std::fs::hard_link(a, b))?;
        }
    }
    Ok(migrated_legacy)
}

fn legacy_titles_cache_dir() -> Option<PathBuf> {
    dirs::cache_dir().map(|c| c.join("cameras"))
}

// Migra devices.conf antigo (pasta atual) e .titles (~/.cache/cameras), sem sobrescrever.
pub(crate) fn migrate(conf: &Path) -> Result<Option<PathBuf>, String> {
    let old = legacy_titles_cache_dir();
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

fn is_before_import_backup_name(name: &str) -> bool {
    name.strip_prefix(BEFORE_IMPORT_PREFIX)
        .and_then(|s| s.strip_suffix(BEFORE_IMPORT_SUFFIX))
        .is_some_and(|hex| {
            hex.len() == 16 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn list_before_import_backups(conf: &Path) -> Vec<(PathBuf, std::time::SystemTime, String)> {
    let Ok(entries) = std::fs::read_dir(conf) else { return Vec::new() };
    let mut out = Vec::new();
    for e in entries.flatten() {
        let p = e.path();
        let Some(name) = e.file_name().to_str().map(str::to_string) else { continue };
        if !is_before_import_backup_name(&name) {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(&p) else { continue };
        if !meta.is_file() {
            continue;
        }
        let mtime = meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        out.push((p, mtime, name));
    }
    out
}

fn prune_before_import_backups(conf: &Path, keep: usize, protect: Option<&Path>) {
    let mut items = list_before_import_backups(conf);
    if items.len() <= keep {
        return;
    }
    items.sort_by(|a, b| {
        let pa = protect.is_some_and(|p| p == a.0);
        let pb = protect.is_some_and(|p| p == b.0);
        pb.cmp(&pa).then_with(|| b.1.cmp(&a.1)).then_with(|| b.2.cmp(&a.2))
    });
    for (p, _, _) in items.into_iter().skip(keep) {
        let _ = std::fs::remove_file(p);
    }
}

fn save_backup_copy(s: &S) -> Result<PathBuf, String> {
    let raw = read_conf(&s.conf)?.ok_or("Cadastro atual ausente")?;
    let copia = if s.legacy_unencrypted {
        if model::parse(&raw)? != s.devices {
            return Err("O cadastro mudou desde a abertura".into());
        }
        crypto::encrypt(&raw, &s.pw)?
    } else {
        if model::parse(&crypto::decrypt(&raw, &s.pw).map_err(|e| e.to_string())?)? != s.devices {
            return Err("O cadastro mudou desde a abertura".into());
        }
        raw
    };
    write_exclusive_file(&s.conf, BEFORE_IMPORT_PREFIX, BEFORE_IMPORT_SUFFIX, copia.as_bytes())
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
    f.is_empty() || d.name.to_lowercase().contains(&f) || d.ip.to_lowercase().contains(&f)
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

fn dev_name_key(d: &Device) -> DevNameKey {
    (d.ip.clone(), d.user.clone(), d.pass.clone(), d.brand.clone())
}

fn supports_dev_names(d: &Device) -> bool {
    matches!(d.typ.as_str(), "dvr" | "nvr")
}

fn channel_custom_name(
    user_titles: &BTreeMap<u32, String>,
    dev_entry: Option<&Result<BTreeMap<u32, String>, String>>,
    ch: u32,
) -> Option<String> {
    if let Some(u) = user_titles.get(&ch).map(|s| s.trim()).filter(|s| !s.is_empty()) {
        return Some(u.to_string());
    }
    if let Some(Ok(map)) = dev_entry
        && let Some(n) = map.get(&ch).map(|s| s.trim()).filter(|s| !s.is_empty())
    {
        return Some(n.to_string());
    }
    None
}

fn channel_name(
    user_titles: &BTreeMap<u32, String>,
    dev_entry: Option<&Result<BTreeMap<u32, String>, String>>,
    ch: u32,
) -> String {
    channel_custom_name(user_titles, dev_entry, ch).unwrap_or_else(|| format!("Canal {ch}"))
}

fn mosaic_row_label(
    dev_name: &str,
    ch: u32,
    user_titles: &BTreeMap<u32, String>,
    dev_entry: Option<&Result<BTreeMap<u32, String>, String>>,
) -> String {
    let name = channel_name(user_titles, dev_entry, ch);
    let default_name = format!("Canal {ch}");
    if name == default_name {
        format!("{dev_name} — {default_name}")
    } else {
        format!("{dev_name} — {default_name} ({name})")
    }
}

fn player_channel_names(
    d: &Device,
    user_titles: &BTreeMap<u32, String>,
    dev_entry: Option<&Result<BTreeMap<u32, String>, String>>,
) -> Vec<String> {
    (1..=channels(d))
        .map(|n| channel_name(user_titles, dev_entry, n))
        .collect()
}

fn view_rows_from(
    d: &Device,
    user_titles: &BTreeMap<u32, String>,
    dev_entry: Option<&Result<BTreeMap<u32, String>, String>>,
) -> Vec<ChRow> {
    (1..=channels(d))
        .map(|n| ChRow {
            label: channel_name(user_titles, dev_entry, n).into(),
            on: false,
        })
        .collect()
}

fn should_fetch_dev_names(s: &S, d: &Device, retry_transient: bool) -> bool {
    if !supports_dev_names(d) {
        return false;
    }
    let key = dev_name_key(d);
    if s.dev_names_busy.contains(&key) {
        return false;
    }
    match s.dev_names.get(&key) {
        None => true,
        Some(Ok(_)) => false,
        Some(Err(e)) if e == names::AUTH_ERR => false,
        Some(Err(_)) => retry_transient,
    }
}

fn take_dev_names_batch(s: &mut S, devs: Vec<Device>, retry_transient: bool) -> Vec<Device> {
    let mut out = Vec::new();
    for d in devs {
        if should_fetch_dev_names(s, &d, retry_transient) {
            s.dev_names_busy.insert(dev_name_key(&d));
            out.push(d);
        }
    }
    out
}

fn record_dev_names_result(
    s: &mut S,
    key: &DevNameKey,
    res: Result<BTreeMap<u32, String>, String>,
) -> bool {
    s.dev_names_busy.remove(key);
    if !s.devices.iter().any(|d| dev_name_key(d) == *key) {
        return false;
    }
    let ok = res.is_ok();
    s.dev_names.insert(key.clone(), res);
    ok
}

fn apply_dev_names_to_ui(ui: &MainWindow, sh: &Sh, key: &DevNameKey) {
    let page = ui.get_page();
    let sel = ui.get_sel();
    let (conf, dev_entry, view_dev, mosaic_targets, player_dev) = {
        let s = sh.lock().unwrap();
        let Some(entry) = s.dev_names.get(key).cloned() else { return };
        if entry.is_err() || !s.devices.iter().any(|d| dev_name_key(d) == *key) {
            return;
        }
        // listas atualizam mesmo escondidas atrás do vídeo: voltam na tela com o nome certo
        let view_dev = if s.view_dev_key.as_ref() == Some(key) {
            dev_at(&s, sel).filter(|d| dev_name_key(d) == *key)
        } else {
            None
        };
        let mosaic_targets: Vec<(usize, Device, u32)> = s
            .mosaic_keys
            .iter()
            .enumerate()
            .filter_map(|(row_idx, (row_key, row_dev_name, ch))| {
                if row_key != key {
                    return None;
                }
                let d = s
                    .devices
                    .iter()
                    .find(|d| dev_name_key(d) == *key && d.name == *row_dev_name)?;
                Some((row_idx, d.clone(), *ch))
            })
            .collect();
        let player_dev = if page == "player" && s.player_dev_key.as_ref() == Some(key) {
            s.devices
                .iter()
                .find(|d| dev_name_key(d) == *key && d.name == s.player_dev)
                .cloned()
        } else {
            None
        };
        (s.conf.clone(), entry, view_dev, mosaic_targets, player_dev)
    };

    if let Some(d) = view_dev {
        let t = rtsp::load_titles(&conf, &d);
        let m = ui.get_v_ch();
        let count = m.row_count().min(channels(&d) as usize);
        for i in 0..count {
            if let Some(mut r) = m.row_data(i) {
                r.label = channel_name(&t, Some(&dev_entry), (i + 1) as u32).into();
                m.set_row_data(i, r);
            }
        }
    }
    if !mosaic_targets.is_empty() {
        let mut titles_cache: HashMap<String, BTreeMap<u32, String>> = HashMap::new();
        let m = ui.get_m_ch();
        for (row_idx, d, ch) in mosaic_targets {
            let t = titles_cache
                .entry(d.name.clone())
                .or_insert_with(|| rtsp::load_titles(&conf, &d));
            if let Some(mut r) = m.row_data(row_idx) {
                r.label = mosaic_row_label(&d.name, ch, t, Some(&dev_entry)).into();
                m.set_row_data(row_idx, r);
            }
        }
    }
    if let Some(d) = player_dev {
        let t = rtsp::load_titles(&conf, &d);
        let ch_names = player_channel_names(&d, &t, Some(&dev_entry));
        if let Some(title) = player::update_channel_names(ch_names) {
            ui.set_player_title(title.into());
        }
    }
}

fn spawn_fetch_dev_names(devs: Vec<Device>, retry_transient: bool, sh: &Sh, w: &Weak<MainWindow>) {
    let batch = {
        let mut s = sh.lock().unwrap();
        take_dev_names_batch(&mut s, devs, retry_transient)
    };
    if batch.is_empty() {
        return;
    }
    let workers = batch.len().min(4);
    let queue = Arc::new(Mutex::new(VecDeque::from(batch)));
    for _ in 0..workers {
        let queue = queue.clone();
        let sh = sh.clone();
        let w = w.clone();
        std::thread::spawn(move || {
            loop {
                let Some(d) = queue.lock().unwrap().pop_front() else { break };
                let key = dev_name_key(&d);
                if sh.lock().unwrap().closing {
                    sh.lock().unwrap().dev_names_busy.remove(&key);
                    continue;
                }
                let res = names::fetch(&d);
                let updated = {
                    let mut s = sh.lock().unwrap();
                    record_dev_names_result(&mut s, &key, res)
                };
                if updated {
                    let sh_ui = sh.clone();
                    let _ = w.upgrade_in_event_loop(move |ui| {
                        apply_dev_names_to_ui(&ui, &sh_ui, &key);
                    });
                }
            }
        });
    }
}

fn close_ptz(ui: &MainWindow, sh: &Sh, w: &Weak<MainWindow>) {
    {
        let mut s = sh.lock().unwrap();
        stop_and_invalidate_ptz(&mut s, w);
    }
    ui.set_ptz_on(false);
    ui.set_z_ready(false);
    ui.set_z_zoom(false);
}

fn start_ptz(ui: &MainWindow, sh: &Sh, w: &Weak<MainWindow>) {
    let (d, ch, ptz_epoch) = {
        let mut s = sh.lock().unwrap();
        let Some(d) = dev_at(&s, ui.get_sel()) else { return };
        let sel = ui.get_v_sel();
        if sel < 0 || sel as u32 >= channels(&d) { return; }
        let ch = sel as u32 + 1;
        stop_and_invalidate_ptz(&mut s, w);
        s.ptz_refused = false;
        (d, ch, s.ptz_gen)
    };
    ui.set_z_ready(false);
    ui.set_z_zoom(false);
    ui.set_z_info("Conectando ao ONVIF…".into());
    ui.set_ptz_on(true);
    let sh2 = sh.clone();
    let w = w.clone();
    std::thread::spawn(move || {
        let mut p = onvif::Ptz::new(&d.ip, &d.user, &d.pass);
        let cancelled = || sh2.lock().unwrap().ptz_gen != ptz_epoch;
        match p.connect(ch, d.typ == "cam", &cancelled) {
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
                    if sh3.lock().unwrap().ptz_gen != ptz_epoch || !ui.get_ptz_on() { return; }
                    ui.set_z_ready(true);
                    ui.set_z_zoom(z);
                    ui.set_z_info("Segure o botão para mover; solte para parar.".into());
                });
            }
            Err(e) => {
                {
                    let mut s = sh2.lock().unwrap();
                    if s.ptz_gen != ptz_epoch { return; }
                    s.ptz_refused = e.contains("Usuário ou senha recusados");
                }
                let sh3 = sh2.clone();
                let _ = w.upgrade_in_event_loop(move |ui| {
                    if sh3.lock().unwrap().ptz_gen != ptz_epoch || !ui.get_ptz_on() { return; }
                    ui.set_z_info(format!("Falha ONVIF: {e}").into());
                });
            }
        }
    });
}

/// `for_ptz`: o player externo recebe só o canal escolhido; se trocasse de canal, o PTZ moveria outra câmera.
fn open_live(ui: &MainWindow, sh: &Sh, w: &Weak<MainWindow>, for_ptz: bool) -> bool {
    let (d, conf, dev_entry) = {
        let s = sh.lock().unwrap();
        let Some(idx) = usize::try_from(ui.get_sel()).ok() else { return false };
        let Some(d) = s.devices.get(idx).cloned() else { return false };
        if let Err(e) = ensure_device_usable(&s, idx) {
            toast(w, e);
            return false;
        }
        let key = dev_name_key(&d);
        (d, s.conf.clone(), s.dev_names.get(&key).cloned())
    };
    if channels(&d) > model::MAX_CANAIS {
        toast(w, format!("{} excede o limite operacional de {} canais", d.name, model::MAX_CANAIS));
        return false;
    }
    close_ptz(ui, sh, w);
    let single_cam = d.typ == "cam";
    let main = ui.get_stream() == "Principal";
    let urls: Vec<String> = (1..=channels(&d)).map(|n| rtsp::live_url(&d, n, main)).collect();
    let start = if single_cam {
        0
    } else {
        (ui.get_v_sel().max(0) as usize).min(urls.len().saturating_sub(1))
    };
    let user_titles = rtsp::load_titles(&conf, &d);
    let ch_names = player_channel_names(&d, &user_titles, dev_entry.as_ref());
    if player::AVAILABLE.load(SeqCst) {
        player::set_device_name(&d.name, ch_names, single_cam);
        match player::play(&urls, start) {
            Ok(()) => {
                {
                    let mut s = sh.lock().unwrap();
                    s.player_dev = d.name.clone();
                    s.player_dev_key = Some(dev_name_key(&d));
                    s.video_open = true;
                }
                notify_monitor();
                ui.set_v_sel(start as i32);
                let title = player::loading_title().unwrap_or_else(|| {
                    if single_cam {
                        format!("{} — carregando…", d.name)
                    } else {
                        format!("{} — carregando canal {}/{}", d.name, start + 1, urls.len())
                    }
                });
                ui.set_player_title(title.into());
                ui.set_modal("".into());
                ui.set_page("player".into());
                return true;
            }
            Err(e) => toast(w, e),
        }
    }
    let (urls, start) = if for_ptz {
        toast(w, format!("Abrindo canal {}", start + 1));
        (&urls[start..=start], 0)
    } else {
        toast(w, format!("Abrindo canal {} (← → troca de canal)", start + 1));
        (&urls[..], start)
    };
    let guard = ExtVideoGuard::acquire(sh);
    let w_err = w.clone();
    match rtsp::play_live_list(
        urls,
        start,
        Some(Box::new(move |_| {
            toast(&w_err, "Falha na reprodução de vídeo");
        })),
        Some(Box::new(move || drop(guard))),
    ) {
        Ok(()) => true,
        Err(e) => {
            toast(w, e);
            false
        }
    }
}

fn nav_player(ui: &MainWindow, sh: &Sh, w: &Weak<MainWindow>, delta: i32, goto: Option<usize>) {
    let was_ptz = ui.get_ptz_on();
    {
        let mut s = sh.lock().unwrap();
        stop_and_invalidate_ptz(&mut s, w);
    }
    ui.set_z_ready(false);
    ui.set_z_zoom(false);
    match player::nav(delta, goto) {
        Ok((p, n)) => {
            ui.set_v_sel(p.saturating_sub(1) as i32);
            let title = player::loading_title().unwrap_or_else(|| {
                let name = sh.lock().unwrap().player_dev.clone();
                format!("{name} — carregando canal {p}/{n}")
            });
            ui.set_player_title(title.into());
            if was_ptz && !sh.lock().unwrap().ptz_refused {
                start_ptz(ui, sh, w);
            }
        }
        Err(e) => {
            if was_ptz {
                ui.set_ptz_on(false);
            }
            toast(w, e);
        }
    }
}

fn open_device_with_live(
    ui: &MainWindow,
    sh: &Sh,
    w: &Weak<MainWindow>,
    live_fn: impl FnOnce(&MainWindow, &Sh, &Weak<MainWindow>),
) {
    close_ptz(ui, sh, w);
    let (d, conf, dev_entry) = {
        let mut s = sh.lock().unwrap();
        let Some(idx) = usize::try_from(ui.get_sel()).ok() else { return };
        let Some(d) = s.devices.get(idx).cloned() else { return };
        if let Err(e) = ensure_device_usable(&s, idx) {
            toast(w, e);
            return;
        }
        if channels(&d) > model::MAX_CANAIS {
            toast(w, format!("{} excede o limite operacional de {} canais", d.name, model::MAX_CANAIS));
            return;
        }
        let key = dev_name_key(&d);
        s.view_dev_key = if d.typ == "cam" { None } else { Some(key.clone()) };
        (d, s.conf.clone(), s.dev_names.get(&key).cloned())
    };
    if d.typ == "cam" {
        ui.set_v_single(true);
        ui.set_v_sel(0);
        live_fn(ui, sh, w);
        return;
    }
    let user_titles = rtsp::load_titles(&conf, &d);
    ui.set_v_single(false);
    ui.set_v_title(format!("{} — {}", d.name, d.ip).into());
    ui.set_v_ch(ModelRc::new(VecModel::from(view_rows_from(&d, &user_titles, dev_entry.as_ref()))));
    ui.set_v_sel(0);
    ui.set_modal("view".into());
    spawn_fetch_dev_names(vec![d], true, sh, w);
}

fn open_device_action(ui: &MainWindow, sh: &Sh, w: &Weak<MainWindow>) {
    open_device_with_live(ui, sh, w, |ui, sh, w| {
        let _ = open_live(ui, sh, w, false);
    });
}

// Sonda canais em lotes paralelos; `on(canal, online)` é chamado após cada lote se não cancelado.
fn probe_all_with(
    d: &Device,
    should_stop: impl Fn() -> bool,
    probe_fn: impl Fn(u32) -> bool + Sync,
    mut on: impl FnMut(u32, bool),
) -> bool {
    let chs: Vec<u32> = (1..=channels(d)).collect();
    for chunk in chs.chunks(8) {
        if should_stop() { return false; }
        let res: Vec<(u32, bool)> = std::thread::scope(|sc| {
            let pf = &probe_fn;
            let hs: Vec<_> = chunk.iter().map(|&c| sc.spawn(move || (c, pf(c)))).collect();
            hs.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        if should_stop() { return false; }
        for (c, ok) in res {
            if should_stop() { return false; }
            on(c, ok);
        }
    }
    true
}

fn probe_all_until(
    d: &Device,
    main: bool,
    should_stop: impl Fn() -> bool + Sync,
    on: impl FnMut(u32, bool),
) -> bool {
    probe_all_with(d, &should_stop, |c| rtsp::probe_until(&rtsp::live_url(d, c, main), 3, &should_stop), on)
}

fn probe_all(d: &Device, main: bool, stop: &AtomicBool, on: impl FnMut(u32, bool)) {
    let _ = probe_all_until(d, main, || stop.load(SeqCst), on);
}

fn monitor_paused(s: &S) -> bool {
    s.video_open || s.ext_video_open > 0
}

struct ExtVideoGuard {
    sh: Sh,
}

impl ExtVideoGuard {
    fn acquire(sh: &Sh) -> Self {
        {
            let mut s = sh.lock().unwrap_or_else(|e| e.into_inner());
            s.ext_video_open += 1;
        }
        notify_monitor();
        Self { sh: sh.clone() }
    }
}

impl Drop for ExtVideoGuard {
    fn drop(&mut self) {
        {
            let mut s = self.sh.lock().unwrap_or_else(|e| e.into_inner());
            s.ext_video_open = s.ext_video_open.saturating_sub(1);
        }
        notify_monitor();
    }
}

fn reachable_addrs(addrs: impl IntoIterator<Item = std::net::SocketAddr>, timeout: Duration) -> bool {
    addrs.into_iter().any(|a| TcpStream::connect_timeout(&a, timeout).is_ok())
}

fn reachable(d: &Device) -> bool {
    let Ok(addrs) = format!("{}:{}", d.ip, d.port).to_socket_addrs() else { return false };
    reachable_addrs(addrs, Duration::from_secs(2))
}

fn monitor_cv() -> &'static Condvar {
    static CV: std::sync::OnceLock<Condvar> = std::sync::OnceLock::new();
    CV.get_or_init(Condvar::new)
}

fn notify_monitor() {
    monitor_cv().notify_all();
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
        if s.closing {
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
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
        {
            let s = sh.lock().unwrap();
            if s.closing || s.rev != rev {
                return;
            }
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
            if s.closing || s.rev != rev {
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
        if sh.lock().unwrap().closing { return; }
        let Ok(dir) = rtsp::private_dir() else { return };
        let sh_snap = sh.clone();
        let sh2 = sh.clone();
        capture_thumbs_with(
            &sh,
            dir,
            reachable,
            move |d, p| rtsp::snapshot_until(&rtsp::live_url(d, 1, false), p, || sh_snap.lock().unwrap().closing),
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
            let mut s = sh.lock().unwrap();
            while !s.closing && monitor_paused(&s) {
                s = monitor_cv().wait(s).unwrap();
            }
            if s.closing { return; }
            (s.devices.clone(), s.rev)
        };
        let mut interrupted = false;
        if !has_conflicts(&devs) {
            for d in &devs {
                {
                    let s = sh.lock().unwrap();
                    if s.closing { return; }
                    if s.rev != rev || monitor_paused(&s) { interrupted = true; break; }
                }
                let r = if channels(d) > model::MAX_CANAIS {
                    ("LIMITE >256".to_string(), 1)
                } else if !reachable(d) {
                    ("OFFLINE".to_string(), 0)
                } else {
                    let mut n = 0;
                    let completed = probe_all_until(
                        d,
                        false,
                        || {
                            let s = sh.lock().unwrap();
                            s.closing || s.rev != rev || monitor_paused(&s)
                        },
                        |_, ok| if ok { n += 1 },
                    );
                    if !completed {
                        interrupted = true;
                        break;
                    }
                    let total = channels(d);
                    (format!("{n} / {total}"), if n == total { 2 } else { 1 })
                };
                let was = {
                    let mut s = sh.lock().unwrap();
                    if s.closing { return; }
                    if s.rev != rev || monitor_paused(&s) { interrupted = true; break; }
                    s.status.insert(d.name.clone(), r.clone())
                };
                if r.0 == "OFFLINE" && was.is_some_and(|(s, _)| s != "OFFLINE") {
                    let m = format!("{} ficou OFFLINE", d.name);
                    toast(&w, m.clone());
                    // L2: espera o notify-send em thread curta (não deixa zumbi); só no Linux (W5)
                    #[cfg(unix)]
                    {
                        let _ = std::thread::spawn(move || {
                            let _ = proc::cmd("notify-send").args(["-a", "SKALD SUITE CAM", "-u", "critical", "Câmera offline", &m]).status();
                        });
                    }
                }
                let st = sh.clone();
                if w.upgrade_in_event_loop(move |ui| rebuild(&ui, &st.lock().unwrap())).is_err() { return; }
            }
        }
        if !interrupted {
            let mut s = sh.lock().unwrap();
            let deadline = Instant::now() + Duration::from_secs(15);
            while !s.closing && s.rev == rev && !monitor_paused(&s) {
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else { break };
                let (guard, res) = monitor_cv().wait_timeout(s, rem).unwrap();
                s = guard;
                if res.timed_out() { break; }
            }
            if s.closing { return; }
        }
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
            if a.chars().count() < MIN_PASS_LEN {
                return Err("Mínimo 8 caracteres".into());
            }
            if a != b {
                return Err("As senhas não conferem".into());
            }
            save(&s.conf, &[], a).map_err(|e| format!("Erro ao salvar: {e}"))?;
            (Vec::new(), false)
        }
        ConfKind::Legacy(devs) => {
            if a.chars().count() < MIN_PASS_LEN {
                return Err("Mínimo 8 caracteres".into());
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
                Err(crypto::DecryptError::Format | crypto::DecryptError::Utf8) => {
                    return Err("Cadastro corrompido ou formato inválido".into());
                }
                Err(crypto::DecryptError::Auth) => {
                    let n = FAILS.fetch_add(1, SeqCst) + 1;
                    if n >= 5 {
                        LOCK_UNTIL.store(now_s() + 30 * (n as u64 - 4), SeqCst);
                    }
                    return Err("Senha incorreta ou arquivo alterado".into());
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

fn is_same_titles_target(conf: &Path, old_dev: &Device, new_dev: &Device) -> bool {
    if same_titles_path(old_dev, new_dev) {
        return true;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let same_id = |a: std::io::Result<std::fs::Metadata>, b: std::io::Result<std::fs::Metadata>| {
            matches!((a, b), (Ok(mo), Ok(mn)) if mo.dev() == mn.dev() && mo.ino() == mn.ino())
        };
        let old_path = rtsp::titles_path(conf, old_dev);
        let new_path = rtsp::titles_path(conf, new_dev);
        if same_id(std::fs::symlink_metadata(&old_path), std::fs::symlink_metadata(&new_path))
            || same_id(std::fs::metadata(&old_path), std::fs::metadata(&new_path))
        {
            return true;
        }
    }
    #[cfg(not(unix))]
    let _ = conf;
    false
}

fn save_channel_title(s: &S, idx: usize, ch: u32, title: &str) -> Result<(), String> {
    let Some(d) = s.devices.get(idx) else { return Ok(()) };
    ensure_device_usable(s, idx)?;
    if let Some(other) = s
        .devices
        .iter()
        .enumerate()
        .find_map(|(j, o)| (j != idx && is_same_titles_target(&s.conf, o, d)).then_some(o))
    {
        return Err(format!(
            "Os títulos são compartilhados com \"{}\"; é preciso renomear um dos dispositivos",
            other.name
        ));
    }
    if let Some(cache_old) = s.legacy_titles_cache.as_deref()
        && is_titles_migration_pending(&s.conf, cache_old, d)?
    {
        return Err(format!(
            "Não é possível editar títulos antes de concluir a migração de títulos em {}. Corrija o acesso à pasta antiga (ou remova-a) e reabra o programa.",
            cache_old.display()
        ));
    }
    rtsp::save_title(&s.conf, d, ch, title).map_err(|e| format!("Erro ao salvar título: {e}"))
}

fn prepare_titles_for_rename(
    conf: &Path,
    old_dev: &Device,
    idx: usize,
    cand: &[Device],
    rename_fn: &impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<Option<(PathBuf, PathBuf)>, String> {
    let new_dev = &cand[idx];
    if is_same_titles_target(conf, old_dev, new_dev) {
        return Ok(None);
    }
    let new_shared = cand.iter().enumerate().any(|(j, d)| j != idx && same_titles_path(d, new_dev));
    if new_shared {
        return Ok(None);
    }
    let new_path = rtsp::titles_path(conf, new_dev);
    match std::fs::symlink_metadata(&new_path) {
        Ok(_) => {
            return Err(format!(
                "Já existe um arquivo de títulos para este nome ({}). Remova ou renomeie o arquivo antes de renomear o dispositivo.",
                new_path.file_name().unwrap_or_default().to_string_lossy()
            ));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("erro ao verificar arquivo de títulos: {e}")),
    }
    let old_shared = cand.iter().enumerate().any(|(j, d)| j != idx && is_same_titles_target(conf, d, old_dev));
    if old_shared {
        return Ok(None);
    }
    let old_path = rtsp::titles_path(conf, old_dev);
    match std::fs::symlink_metadata(&old_path) {
        Ok(m) if m.is_file() || m.file_type().is_symlink() => {
            rename_fn(&old_path, &new_path)
                .map_err(|e| format!("erro ao mover arquivo de títulos: {e}"))?;
            Ok(Some((old_path, new_path)))
        }
        Ok(_) => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("erro ao verificar arquivo de títulos: {e}")),
    }
}

fn remove_titles_after_delete(conf: &Path, target: &Device, remaining: &[Device]) {
    if remaining.iter().any(|d| is_same_titles_target(conf, d, target)) {
        return;
    }
    let old_path = rtsp::titles_path(conf, target);
    if std::fs::symlink_metadata(&old_path).is_ok_and(|m| m.is_file() || m.file_type().is_symlink()) {
        let _ = std::fs::remove_file(&old_path);
    }
}

fn apply_save_form_with(
    s: &mut S,
    d: Device,
    rename_fn: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<(), String> {
    model::validate(&d)?;
    let mut cand = s.devices.clone();
    let (target_idx, old_dev) = match s.editing {
        Some(i) if i < cand.len() => {
            let old = cand[i].clone();
            cand[i] = d;
            (Some(i), Some(old))
        }
        Some(_) => {
            return Err("dispositivo em edição não existe mais".into());
        }
        None => {
            cand.push(d);
            (None, None)
        }
    };
    let old_c = conflict_indices(&s.devices);
    let new_c = if old_c.is_empty() {
        check_names(&cand)?;
        std::collections::BTreeSet::new()
    } else {
        let Some(idx) = target_idx else {
            return Err("Resolva os conflitos existentes antes de adicionar novo dispositivo".into());
        };
        let nc = conflict_indices(&cand);
        if nc.contains(&idx) {
            return Err("Este nome ou arquivo de títulos ainda conflita com outro dispositivo".into());
        }
        if nc.len() >= old_c.len() {
            return Err("A edição não reduziu os conflitos existentes".into());
        }
        nc
    };
    if let (Some(old_d), Some(cache_old)) = (old_dev.as_ref(), s.legacy_titles_cache.as_deref()) {
        check_rename_titles_migration(&s.conf, cache_old, old_d, &cand)?;
    }
    let partial_guard = if let Some(old_d) = old_dev.as_ref() {
        record_dropped_titles_for_migration(&s.conf, &[old_d], &cand)?
    } else {
        None
    };
    let moved_titles = if let (Some(idx), Some(old_d)) = (target_idx, old_dev.as_ref()) {
        match prepare_titles_for_rename(&s.conf, old_d, idx, &cand, &rename_fn) {
            Ok(m) => m,
            Err(e) => {
                if let Some(g) = partial_guard
                    && let Err(re) = rollback_dropped_titles(&s.conf, g)
                {
                    return Err(format!("{e}; também falhou ao desfazer registro de migração: {re}"));
                }
                return Err(e);
            }
        }
    } else {
        None
    };
    let save_res: Result<Option<PathBuf>, String> = (|| {
        let mut bak_created = None;
        if old_c.is_empty() {
            save(&s.conf, &cand, &s.pw)?;
        } else {
            if s.legacy_unencrypted {
                bak_created = Some(save_backup_copy(s)?);
            }
            if new_c.is_empty() {
                save(&s.conf, &cand, &s.pw)?;
            } else {
                save_write_raw(&s.conf, &cand, &s.pw)?;
            }
        }
        Ok(bak_created)
    })();
    let bak_created = match save_res {
        Ok(bak) => bak,
        Err(e) => {
            let mut err = e;
            if let Some((old_p, new_p)) = moved_titles
                && let Err(re) = rename_fn(&new_p, &old_p)
            {
                err = format!("{err}; também falhou ao restaurar arquivo de títulos: {re}");
            }
            if let Some(g) = partial_guard
                && let Err(re) = rollback_dropped_titles(&s.conf, g)
            {
                err = format!("{err}; também falhou ao desfazer registro de migração: {re}");
            }
            return Err(err);
        }
    };
    if !old_c.is_empty() {
        s.legacy_unencrypted = false;
    }
    if let Some(bak) = bak_created {
        prune_before_import_backups(&s.conf, 3, Some(&bak));
    }
    s.devices = cand;
    s.editing = None;
    s.rev = s.rev.wrapping_add(1);
    s.status.clear();
    s.thumbs.clear();
    s.need_thumbs = !has_conflicts(&s.devices);
    notify_monitor();
    Ok(())
}

fn apply_save_form(s: &mut S, d: Device) -> Result<(), String> {
    apply_save_form_with(s, d, |a, b| std::fs::rename(a, b))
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
    } else if !old_c.contains(&idx) && has_conflicts(&cand) {
        return Err("Resolva ou exclua primeiro um dispositivo em conflito".into());
    }
    let partial_guard = record_dropped_titles_for_migration(&s.conf, &[&target], &cand)?;
    let save_res: Result<Option<PathBuf>, String> = (|| {
        let mut bak_created = None;
        if old_c.is_empty() {
            save(&s.conf, &cand, &s.pw)?;
        } else {
            if s.legacy_unencrypted {
                bak_created = Some(save_backup_copy(s)?);
            }
            if !has_conflicts(&cand) {
                save(&s.conf, &cand, &s.pw)?;
            } else {
                save_write_raw(&s.conf, &cand, &s.pw)?;
            }
        }
        Ok(bak_created)
    })();
    let bak_created = match save_res {
        Ok(bak) => bak,
        Err(e) => {
            if let Some(g) = partial_guard
                && let Err(re) = rollback_dropped_titles(&s.conf, g)
            {
                return Err(format!("{e}; também falhou ao desfazer registro de migração: {re}"));
            }
            return Err(e);
        }
    };
    if !old_c.is_empty() {
        s.legacy_unencrypted = false;
    }
    if let Some(bak) = bak_created {
        prune_before_import_backups(&s.conf, 3, Some(&bak));
    }
    remove_titles_after_delete(&s.conf, &target, &cand);
    s.devices = cand;
    s.pending_delete = None;
    s.rev = s.rev.wrapping_add(1);
    s.status.remove(&target.name);
    s.thumbs.clear();
    s.need_thumbs = !has_conflicts(&s.devices);
    notify_monitor();
    Ok(target)
}

fn apply_new_pass(s: &mut S, cur: &str, a: &str, b: &str) -> Result<(), String> {
    if cur != s.pw {
        return Err("Senha atual incorreta".into());
    }
    if a.chars().count() < MIN_PASS_LEN {
        return Err("Mínimo 8 caracteres".into());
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
    let raw = std::fs::read_to_string(p).map_err(|e| format!("Erro ao ler backup: {e}"))?;
    let txt = crypto::decrypt(raw.trim(), pw).map_err(|e| match e {
        crypto::DecryptError::Format | crypto::DecryptError::Utf8 => {
            "Cadastro corrompido ou formato inválido".to_string()
        }
        crypto::DecryptError::Auth => "Senha incorreta ou arquivo alterado".to_string(),
    })?;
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
    let dropped: Vec<&Device> = s.devices.iter().collect();
    let partial_guard = record_dropped_titles_for_migration(&s.conf, &dropped, &cand)?;
    let res: Result<PathBuf, String> = (|| {
        let bak_path = save_backup_copy(s).map_err(|e| format!("Falha ao preservar cópia atual: {e}"))?;
        save(&s.conf, &cand, &s.pw).map_err(|e| format!("Erro ao salvar importação: {e}"))?;
        Ok(bak_path)
    })();
    let bak_path = match res {
        Ok(p) => p,
        Err(e) => {
            if let Some(g) = partial_guard
                && let Err(re) = rollback_dropped_titles(&s.conf, g)
            {
                return Err(format!("{e}; também falhou ao desfazer registro de migração: {re}"));
            }
            return Err(e);
        }
    };
    prune_before_import_backups(&s.conf, 3, Some(&bak_path));
    s.devices = cand;
    s.pending_import = None;
    s.import_path = None;
    s.legacy_unencrypted = false;
    s.rev = s.rev.wrapping_add(1);
    s.status.clear();
    s.thumbs.clear();
    s.need_thumbs = true;
    notify_monitor();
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
    let mut legacy_plain_path = None;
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
                match migrate(&conf) {
                    Err(e) => {
                        blocked = true;
                        initial_err = e;
                    }
                    Ok(_) => {
                        match read_conf(&conf).and_then(classify_conf) {
                            Ok(k) => match resolve_legacy_plain_path(&conf, &k, Path::new("devices.conf")) {
                                Ok(leg) => {
                                    legacy_plain_path = leg;
                                    conf_kind = k;
                                }
                                Err(e) => {
                                    blocked = true;
                                    initial_err = format!("Cadastro bloqueado por erro: {e}");
                                }
                            },
                            Err(e) => {
                                blocked = true;
                                initial_err = format!("Cadastro bloqueado por erro: {e}");
                            }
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
        legacy_titles_cache: legacy_titles_cache_dir(),
        blocked,
        legacy_plain_path,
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
            let (conflict_msg, legacy_notice) = {
                let mut s = sh.lock().unwrap();
                match complete_login(&mut s, kind, &a, &b) {
                    Ok(msg) => {
                        rebuild(&ui, &s);
                        let notice = if msg.is_none()
                            && matches!(kind, ConfKind::Legacy(_) | ConfKind::Encrypted(_))
                            && !s.legacy_unencrypted
                        {
                            take_legacy_notice(&mut s).map(|p| (s.conf.clone(), p))
                        } else {
                            None
                        };
                        (msg, notice)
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
                if let Some((conf, p)) = legacy_notice {
                    show_legacy_notice(&w, conf, format!("Cadastro cifrado salvo. O legado em texto puro continua em: {}", p.display()));
                }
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
        let legacy_notice = {
            let mut s = sh.lock().unwrap();
            let was_legacy = s.legacy_unencrypted;
            if let Err(e) = apply_save_form(&mut s, d) {
                toast(&w, if e.starts_with("Erro ao ") { e } else { format!("Erro ao salvar: {e}") });
                return;
            }
            rebuild(&ui, &s);
            if was_legacy && !s.legacy_unencrypted { take_legacy_notice(&mut s).map(|p| (s.conf.clone(), p)) } else { None }
        };
        ui.set_modal("".into());
        if let Some((conf, p)) = legacy_notice {
            show_legacy_notice(&w, conf, format!("Dispositivo salvo. O legado em texto puro continua em: {}", p.display()));
        } else {
            toast(&w, "Dispositivo salvo");
        }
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
        let legacy_notice = {
            let mut s = sh.lock().unwrap();
            if s.pending_delete.is_none() {
                ui.set_modal("".into());
                return;
            }
            let was_legacy = s.legacy_unencrypted;
            match confirm_delete(&mut s, &ui.get_filter()) {
                Ok(_) => {
                    ui.set_sel(-1);
                    rebuild(&ui, &s);
                    if was_legacy && !s.legacy_unencrypted { take_legacy_notice(&mut s).map(|p| (s.conf.clone(), p)) } else { None }
                }
                Err(e) => {
                    if s.pending_delete.is_none() {
                        ui.set_modal("".into());
                    }
                    toast(&w, e);
                    return;
                }
            }
        };
        ui.set_modal("".into());
        if let Some((conf, p)) = legacy_notice {
            show_legacy_notice(&w, conf, format!("Cadastro cifrado salvo. O legado em texto puro continua em: {}", p.display()));
        }
        ensure_workers_running(&w, &sh);
    });
    cb!(on_filter_changed, |ui, sh, _w| { rebuild(&ui, &sh.lock().unwrap()); });
    cb!(on_close_modal, |ui, sh, w| {
        {
            let mut s = sh.lock().unwrap();
            s.diag_stop.store(true, SeqCst);
            s.pending_import = None;
            s.pending_delete = None;
            s.view_dev_key = None;
            stop_and_invalidate_ptz(&mut s, &w);
        }
        ui.set_ptz_on(false);
        ui.set_z_ready(false);
        ui.set_z_zoom(false);
        ui.set_pr_cur("".into()); ui.set_pr_a("".into()); ui.set_pr_b("".into());
        ui.set_modal("".into());
    });

    // ---------- dispositivo ----------
    cb!(on_open_device, |ui, sh, w| {
        open_device_action(&ui, &sh, &w);
    });
    cb!(on_open_web, |ui, sh, _w| {
        let sel = ui.get_sel();
        if let Some(d) = dev_at(&sh.lock().unwrap(), sel) {
            let url = format!("http://{}", d.ip);
            // W5: no Windows o explorer retorna código != 0 mesmo em sucesso; não tratar como erro
            #[cfg(windows)]
            {
                let _ = std::thread::spawn(move || {
                    let _ = proc::cmd("explorer").arg(url.as_str()).status();
                });
            }
            #[cfg(unix)]
            {
                let _ = std::thread::spawn(move || {
                    let _ = proc::cmd("xdg-open").arg(url.as_str()).status();
                });
            }
        }
    });
    cb!(on_live, |ui, sh, w| {
        let _ = open_live(&ui, &sh, &w, false);
    });
    cb!(on_view_ptz, |ui, sh, w| {
        if open_live(&ui, &sh, &w, true) {
            start_ptz(&ui, &sh, &w);
        }
    });
    cb!(on_player_nav, |ui, sh, w, delta| {
        nav_player(&ui, &sh, &w, delta, None);
    });
    cb!(on_player_goto, |ui, sh, w, i| {
        nav_player(&ui, &sh, &w, 0, Some(i.max(0) as usize));
    });
    cb!(on_grid_retry, |_ui, _sh, _w, i| {
        if let Ok(idx) = usize::try_from(i) {
            player::retry_grid_slot(idx);
        }
    });
    cb!(on_player_close, |ui, sh, w| {
        close_ptz(&ui, &sh, &w);
        player::stop(); ui.window().set_fullscreen(false);
        let grid = ui.get_page() == "grid";
        let single = ui.get_v_single();
        ui.set_page("main".into());
        ui.set_modal(if grid { "mosaic" } else if single { "" } else { "view" }.into());
        {
            let mut s = sh.lock().unwrap();
            s.video_open = false;
            s.player_dev_key = None;
        }
        notify_monitor();
    });
    cb!(on_player_info, |ui, sh, _w| {
        player::mark_info_shown();
        let name = sh.lock().unwrap().player_dev.clone();
        let ch_txt = if ui.get_v_single() {
            String::new()
        } else {
            match player::current_channel() {
                Some((p, n)) => format!("canal {p}/{n} · "),
                None => String::new(),
            }
        };
        ui.set_player_title(format!("{name} — {ch_txt}{}", player::info()).into());
    });
    cb!(on_player_fs, |ui, _sh, _w| { let w = ui.window(); w.set_fullscreen(!w.is_fullscreen()); });
    cb!(on_rename, |ui, sh, w| {
        close_ptz(&ui, &sh, &w);
        let (d, conf, dev_entry) = {
            let mut s = sh.lock().unwrap();
            let Some(d) = dev_at(&s, ui.get_sel()) else { return };
            s.prompt = "rename".into();
            let key = dev_name_key(&d);
            (d, s.conf.clone(), s.dev_names.get(&key).cloned())
        };
        let ch = ui.get_v_sel() as u32 + 1;
        let user_titles = rtsp::load_titles(&conf, &d);
        let cur_name = channel_custom_name(&user_titles, dev_entry.as_ref(), ch).unwrap_or_default();
        ui.set_pr_title("Renomear canal".into()); ui.set_pr_label0("".into()); ui.set_pr_label(format!("Nome do canal {ch}").into()); ui.set_pr_label2("".into());
        ui.set_pr_secret(false);
        ui.set_pr_cur("".into());
        ui.set_pr_a(cur_name.into());
        ui.set_pr_b("".into());
        ui.set_modal("prompt".into());
    });
    cb!(on_open_pass, |ui, sh, _w| {
        sh.lock().unwrap().prompt = "newpass".into();
        ui.set_pr_title("Alterar senha".into()); ui.set_pr_label0("SENHA ATUAL".into()); ui.set_pr_label("NOVA SENHA".into()); ui.set_pr_label2("REPITA".into());
        ui.set_pr_secret(true); ui.set_pr_cur("".into()); ui.set_pr_a("".into()); ui.set_pr_b("".into());
        ui.set_modal("prompt".into());
    });
    cb!(on_prompt_ok, |ui, sh, w| {
        let (cur, a, b) = (ui.get_pr_cur().to_string(), ui.get_pr_a().to_string(), ui.get_pr_b().to_string());
        let mut s = sh.lock().unwrap();
        match s.prompt.as_str() {
            "rename" => {
                if let Some(idx) = usize::try_from(ui.get_sel()).ok()
                    && let Some(d) = s.devices.get(idx).cloned()
                {
                    if let Err(e) = save_channel_title(&s, idx, ui.get_v_sel() as u32 + 1, a.trim()) {
                        toast(&w, e);
                        return;
                    }
                    let dev_entry = s.dev_names.get(&dev_name_key(&d)).cloned();
                    let conf = s.conf.clone();
                    drop(s);
                    let t = rtsp::load_titles(&conf, &d);
                    ui.set_v_ch(ModelRc::new(VecModel::from(view_rows_from(&d, &t, dev_entry.as_ref()))));
                }
                ui.set_modal("view".into());
            }
            "newpass" => {
                if let Err(e) = apply_new_pass(&mut s, &cur, &a, &b) {
                    toast(&w, e);
                    return;
                }
                let has_baks = !list_before_import_backups(&s.conf).is_empty();
                ui.set_pr_cur("".into()); ui.set_pr_a("".into()); ui.set_pr_b("".into());
                ui.set_modal("".into());
                if has_baks {
                    toast_for(&w, "Senha alterada (cópias before-import continuam com a senha anterior)", 6);
                } else {
                    toast(&w, "Senha alterada");
                }
            }
            "import" => {
                let Some(p) = s.import_path.clone() else { return };
                match prepare_import_from_path(&mut s, &p, &a) {
                    Ok((cur_n, new_n)) => {
                        ui.set_pr_cur("".into()); ui.set_pr_a("".into()); ui.set_pr_b("".into());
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
        let (bak_path, legacy_notice) = {
            let mut s = sh.lock().unwrap();
            if s.pending_import.is_none() {
                ui.set_modal("".into());
                return;
            }
            let was_legacy = s.legacy_unencrypted;
            match commit_import(&mut s) {
                Ok(p) => {
                    ui.set_sel(-1);
                    rebuild(&ui, &s);
                    let notice = if was_legacy && !s.legacy_unencrypted { take_legacy_notice(&mut s).map(|p| (s.conf.clone(), p)) } else { None };
                    (p, notice)
                }
                Err(e) => {
                    toast(&w, e);
                    return;
                }
            }
        };
        ui.set_modal("".into());
        if let Some((conf, leg)) = legacy_notice {
            show_legacy_notice(&w, conf, format!("Backup importado. Cópia: {}. Legado em texto puro continua em: {}", bak_path.display(), leg.display()));
        } else {
            toast(&w, format!("Backup importado. Cópia anterior: {}", bak_path.display()));
        }
        ensure_workers_running(&w, &sh);
    });

    // ---------- playback ----------
    cb!(on_open_playback, |ui, sh, w| {
        close_ptz(&ui, &sh, &w);
        let now = chrono::Local::now() - chrono::Duration::minutes(10);
        ui.set_p_date(now.format("%Y-%m-%d").to_string().into());
        ui.set_p_time(now.format("%H:%M").to_string().into());
        ui.set_modal("playback".into());
    });
    cb!(on_do_playback, |ui, sh, w, download| {
        let sel = ui.get_sel();
        let Some(d) = dev_at(&sh.lock().unwrap(), sel) else { return };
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
        // M4: recusa fim no futuro com aviso
        if end > chrono::Local::now().naive_local() {
            toast(&w, "O fim do intervalo não pode ser no futuro");
            return;
        };
        let dl_stop = if download {
            let mut s = sh.lock().unwrap();
            if s.dl_stop.is_some() {
                drop(s);
                toast(&w, "Já existe um download em andamento");
                return;
            }
            let stop = Arc::new(AtomicBool::new(false));
            s.dl_stop = Some(stop.clone());
            Some(stop)
        } else {
            None
        };
        let f = "%Y_%m_%d_%H_%M_%S";
        let url = rtsp::playback_url(&d, ch, &start.format(f).to_string(), &end.format(f).to_string());
        ui.set_modal(if ui.get_v_single() { "" } else { "view" }.into());
        let w = w.clone();
        let sh = sh.clone();
        std::thread::spawn(move || {
            if let Some(stop) = dl_stop {
                // W8: nome sugerido usa a mesma limpeza de titles_path
                let name = format!("{}_c{ch}_{}.mp4", rtsp::clean_name(&d.name), start.format("%Y%m%d_%H%M"));
                let Some(p) = rfd::FileDialog::new().set_file_name(name).add_filter("MP4", &["mp4"]).save_file() else {
                    let mut s = sh.lock().unwrap();
                    if s.dl_stop.as_ref().is_some_and(|x| Arc::ptr_eq(x, &stop)) { s.dl_stop = None; }
                    return;
                };
                let label = format!("Baixando {} — Canal {ch}", d.name);
                let _ = w.upgrade_in_event_loop(move |ui| {
                    ui.set_dl_label(label.into());
                    ui.set_dl_pct(0);
                    ui.set_dl_active(true);
                    if ui.get_modal() == "view" {
                        ui.set_modal("".into());
                    }
                });
                let w_prog = w.clone();
                let on_progress = Box::new(move |pct: u8| {
                    let _ = w_prog.upgrade_in_event_loop(move |ui| {
                        ui.set_dl_pct(i32::from(pct));
                    });
                });
                let res = rtsp::download_with("ffmpeg", &url, &p, dur, &stop, Some(on_progress));
                {
                    let mut s = sh.lock().unwrap();
                    if s.dl_stop.as_ref().is_some_and(|x| Arc::ptr_eq(x, &stop)) { s.dl_stop = None; }
                }
                let _ = w.upgrade_in_event_loop(|ui| {
                    ui.set_dl_active(false);
                    ui.set_dl_pct(0);
                    ui.set_dl_label("".into());
                });
                let msg = match res {
                    Ok(outcome) => outcome.message(),
                    Err(e) => e,
                };
                toast(&w, msg);
            } else {
                let guard = ExtVideoGuard::acquire(&sh);
                let w_err = w.clone();
                if let Err(e) = rtsp::play_mpv(
                    &url,
                    false,
                    &[],
                    Some(Box::new(move |_| {
                        toast(&w_err, "Falha na reprodução de vídeo");
                    })),
                    Some(Box::new(move || drop(guard))),
                ) { toast(&w, e); }
            }
        });
    });

    cb!(on_download_cancel, |ui, sh, w| {
        let stop = sh.lock().unwrap().dl_stop.clone();
        if let Some(stop) = stop && !stop.swap(true, SeqCst) {
            ui.set_dl_label("Cancelando download…".into());
            toast(&w, "Cancelando download…");
        }
    });

    // ---------- PTZ ----------
    cb!(on_open_ptz, |ui, sh, w| {
        start_ptz(&ui, &sh, &w);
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
        close_ptz(&ui, &sh, &w);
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
    cb!(on_import_bak, |ui, sh, _w| {
        ui.set_modal("".into());
        let st = sh.clone();
        let w = ui.as_weak();
        std::thread::spawn(move || {
            let Some(p) = rfd::FileDialog::new().add_filter("Backup", &["bak"]).pick_file() else { return };
            let w_cb = w.clone();
            let _ = w.upgrade_in_event_loop(move |ui| {
                if ui.get_page() != "main" {
                    toast(&w_cb, "Importação descartada: volte à tela principal para importar o backup");
                    return;
                }
                {
                    let mut s = st.lock().unwrap();
                    s.import_path = Some(p);
                    s.prompt = "import".into();
                }
                ui.set_pr_title("Importar backup".into()); ui.set_pr_label0("".into()); ui.set_pr_label("SENHA DO BACKUP".into()); ui.set_pr_label2("".into());
                ui.set_pr_secret(true); ui.set_pr_cur("".into()); ui.set_pr_a("".into()); ui.set_pr_b("".into());
                ui.set_modal("prompt".into());
            });
        });
    });

    // ---------- mosaico / mural ----------
    cb!(on_open_mosaic, |ui, sh, w| {
        close_ptz(&ui, &sh, &w);
        let (conf, devs, dev_names_snap) = {
            let s = sh.lock().unwrap();
            if let Some(msg) = conflict_summary(&s.devices) {
                toast(&w, format!("Resolva o conflito antes de abrir o mosaico ({msg})"));
                return;
            }
            if let Some(d) = s.devices.iter().find(|d| channels(d) > model::MAX_CANAIS) {
                toast(&w, format!("{} excede o limite operacional de {} canais", d.name, model::MAX_CANAIS));
                return;
            }
            (s.conf.clone(), s.devices.clone(), s.dev_names.clone())
        };
        let mut chans = vec![];
        let mut mosaic_keys = vec![];
        let mut rows = vec![];
        for (i, d) in devs.iter().enumerate() {
            let t = rtsp::load_titles(&conf, d);
            let key = dev_name_key(d);
            let dev_entry = dev_names_snap.get(&key);
            for c in 1..=channels(d) {
                chans.push((i, c));
                mosaic_keys.push((key.clone(), d.name.clone(), c));
                rows.push(ChRow {
                    label: mosaic_row_label(&d.name, c, &t, dev_entry).into(),
                    on: false,
                });
            }
        }
        {
            let mut s = sh.lock().unwrap();
            s.msel = vec![false; chans.len()];
            s.chans = chans;
            s.mosaic_keys = mosaic_keys;
        }
        ui.set_m_ch(ModelRc::new(VecModel::from(rows)));
        ui.set_modal("mosaic".into());
        spawn_fetch_dev_names(devs, false, &sh, &w);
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
        let mut s = sh.lock().unwrap();
        let sel: Vec<(String, String)> = s.chans.iter().zip(&s.msel).filter(|(_, on)| **on)
            .map(|(&(i, c), _)| (format!("{} C{c}", s.devices[i].name), rtsp::live_url(&s.devices[i], c, main))).collect();
        if sel.is_empty() { toast(&w, "Marque ao menos uma câmera"); return; }
        if sel.len() > player::MAX_MOSAICO { toast(&w, "Máximo de 16 câmeras no mosaico"); return; }
        ui.set_modal("".into());
        let (cols, rows) = grid(sel.len());
        if player::AVAILABLE.load(SeqCst) {
            // muitas células: substream (decodificação em CPU não aguenta vários streams principais)
            let urls: Vec<String> = s.chans.iter().zip(&s.msel).filter(|(_, on)| **on)
                .map(|(&(i, c), _)| rtsp::live_url(&s.devices[i], c, main && sel.len() <= 4)).collect();
            ui.set_grid_cols(cols as i32); ui.set_grid_rows(rows as i32);
            ui.set_grid_titles(ModelRc::new(VecModel::from(sel.iter().map(|(t, _)| slint::SharedString::from(t.as_str())).collect::<Vec<_>>())));
            if player::play_grid(urls, cols, rows) {
                s.video_open = true;
                drop(s);
                notify_monitor();
                ui.set_page("grid".into());
                return;
            }
        }
        drop(s);
        let w_mosaic = w.clone();
        for (k, (title, url)) in sel.iter().enumerate() {
            let guard = ExtVideoGuard::acquire(&sh);
            let w_m = w_mosaic.clone();
            let (c, r) = (k % cols, k / cols);
            let px = if cols > 1 { c * 100 / (cols - 1) } else { 50 };
            let py = if rows > 1 { r * 100 / (rows - 1) } else { 50 };
            let extra = vec!["--ontop".into(), format!("--autofit={}%x{}%", 100 / cols, 100 / rows), format!("--geometry={px}%:{py}%"), format!("--title={title}")];
            if let Err(e) = rtsp::play_mpv(
                url,
                true,
                &extra,
                Some(Box::new(move |_| {
                    toast(&w_m, "Falha na reprodução de vídeo");
                })),
                Some(Box::new(move || drop(guard))),
            ) { toast(&w, e); break; }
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
        s.video_open = true;
        s.wall_stop.store(true, SeqCst);
        let stop = Arc::new(AtomicBool::new(false));
        s.wall_stop = stop.clone();
        notify_monitor();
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
                                let snap_ok = rtsp::snapshot_until(&url, &p, || stop.load(SeqCst));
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
        {
            let mut s = sh.lock().unwrap();
            s.wall_stop.store(true, SeqCst);
            s.video_open = false;
        }
        notify_monitor();
        ui.set_page("main".into());
    });

    {
        let sh_close = sh.clone();
        let w_close = ui.as_weak();
        ui.window().on_close_requested(move || {
            let mut s = sh_close.lock().unwrap();
            s.diag_stop.store(true, SeqCst);
            s.wall_stop.store(true, SeqCst);
            s.closing = true;
            stop_and_invalidate_ptz(&mut s, &w_close);
            drop(s);
            if let Some(ui) = w_close.upgrade() {
                ui.set_ptz_on(false);
                ui.set_z_ready(false);
                ui.set_z_zoom(false);
            }
            notify_monitor();
            slint::CloseRequestResponse::HideWindow
        });
    }

    let run_res = ui.run();
    let (wall_threads, thumbs_dir) = {
        let mut s = sh.lock().unwrap_or_else(|e| e.into_inner());
        s.diag_stop.store(true, SeqCst);
        s.wall_stop.store(true, SeqCst);
        s.closing = true;
        stop_and_invalidate_ptz(&mut s, &ui.as_weak());
        (std::mem::take(&mut s.wall_threads), s.thumbs_dir.take())
    };
    notify_monitor();
    // M2/M9: encerra todos os filhos registrados (mpv, download, capturas e sondagens)
    // antes de aguardar as threads, impedindo criação de novos processos e espera de 8s.
    proc::shutdown_all();
    ptz_flush();
    for h in wall_threads {
        let _ = h.join();
    }
    if let Some(d) = thumbs_dir {
        let _ = std::fs::remove_dir_all(d);
    }
    run_res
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
        let mut child = proc::cmd(exe.to_str().unwrap())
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
            complete_login(&mut st, &ck, "local1234", "local1234").unwrap();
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
            assert_eq!(crypto::decrypt(&copia, "local1234").unwrap(), raw);
            let mut recuperado = S { conf: dir.clone(), ..Default::default() };
            complete_login(&mut recuperado, &classify_conf(Some(copia)).unwrap(), "local1234", "").unwrap();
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
        let msg = complete_login(&mut st, &ck, "12345678", "12345678").unwrap().expect("deve identificar conflito");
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
        assert!(apply_new_pass(&mut st, "pw_antiga", "pw_nova123", "pw_nova123").is_err());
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
                } else if req.contains("GetStreamUri") && req.contains("profA") {
                    "<trt:MediaUri><tt:Uri>rtsp://127.0.0.1/cam/realmonitor?channel=1&amp;subtype=0</tt:Uri></trt:MediaUri>".to_string()
                } else if req.contains("GetStreamUri") && req.contains("profB") {
                    "<trt:MediaUri><tt:Uri>rtsp://127.0.0.1/cam/realmonitor?channel=2&amp;subtype=0</tt:Uri></trt:MediaUri>".to_string()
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
        a.connect(1, false, &|| false).unwrap();
        assert_eq!(a.host(), "127.0.0.1");
        assert_eq!(a.profile(), "profA");
        let mut b = onvif::Ptz::new_with_port("127.0.0.1", port, "u", "p");
        b.connect(2, false, &|| false).unwrap();
        assert_eq!(b.host(), "127.0.0.1");
        assert_eq!(b.profile(), "profB");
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
        c_ok.connect(2, false, &|| false).unwrap();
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

        // 7) Mouse: um clique basta para trocar de campo e para acionar o botão depois de digitar
        let click = |x: f32, y: f32| {
            let position = slint::LogicalPosition::new(x, y);
            let button = slint::platform::PointerEventButton::Left;
            ui.window().dispatch_event(slint::platform::WindowEvent::PointerPressed { position, button });
            ui.window().dispatch_event(slint::platform::WindowEvent::PointerReleased { position, button });
        };
        let send_x = || {
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyPressed { text: "x".into() });
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyReleased { text: "x".into() });
        };
        ui.set_f_name("".into());
        ui.set_f_ip("".into());
        ui.set_modal("form".into());
        slint::platform::update_timers_and_animations();
        click(590.0, 195.0);
        send_x();
        click(590.0, 394.0);
        send_x();
        assert_eq!((ui.get_f_name().as_str(), ui.get_f_ip().as_str()), ("x", "x"));
        click(758.0, 585.0);
        assert_eq!(saves.load(SeqCst), 2);
    }

    #[test]
    fn m7_login_e_importacao_separam_formato_auth_e_leitura() {
        let dir = rtsp::private_dir().unwrap();
        let ds = vec![dev("Cam1", "10.0.0.1", 4)];
        save(&dir, &ds, "senha_certa").unwrap();
        let valid_enc = read_conf(&dir).unwrap().unwrap();

        FAILS.store(0, SeqCst);
        LOCK_UNTIL.store(0, SeqCst);

        // Login: base64 inválido e truncado dizem formato inválido e NÃO contam como tentativa
        let mut st = S { conf: dir.clone(), ..Default::default() };
        let err_b64 = complete_login(&mut st, &ConfKind::Encrypted("!!!invalido!!!".into()), "x", "").unwrap_err();
        assert_eq!(err_b64, "Cadastro corrompido ou formato inválido");
        assert_eq!(FAILS.load(SeqCst), 0);

        let trunc = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [1u8; 20]);
        let err_trunc = complete_login(&mut st, &ConfKind::Encrypted(trunc), "x", "").unwrap_err();
        assert_eq!(err_trunc, "Cadastro corrompido ou formato inválido");
        assert_eq!(FAILS.load(SeqCst), 0);

        // Login: senha incorreta (falha AES-GCM) conta tentativa e diz "Senha incorreta ou arquivo alterado"
        let err_auth = complete_login(&mut st, &ConfKind::Encrypted(valid_enc.clone()), "errada", "").unwrap_err();
        assert_eq!(err_auth, "Senha incorreta ou arquivo alterado");
        assert_eq!(FAILS.load(SeqCst), 1);

        // Login: senha correta zera contagem
        complete_login(&mut st, &ConfKind::Encrypted(valid_enc), "senha_certa", "").unwrap();
        assert_eq!(FAILS.load(SeqCst), 0);

        // Importação: erro de leitura separado, formato separado, auth separado
        let missing = dir.join("nao_existe.bak");
        let e_read = prepare_import_from_path(&mut st, &missing, "qualquer").unwrap_err();
        assert!(e_read.starts_with("Erro ao ler backup:"), "erro: {e_read}");

        let bad_fmt = dir.join("corrompido.bak");
        std::fs::write(&bad_fmt, "BKP:@@@invalido@@@").unwrap();
        let e_fmt = prepare_import_from_path(&mut st, &bad_fmt, "qualquer").unwrap_err();
        assert_eq!(e_fmt, "Cadastro corrompido ou formato inválido");

        let ok_bak = dir.join("valido.bak");
        export_backup(&dir, &ds, "pw_bak123", &ok_bak).unwrap();
        let e_bak_auth = prepare_import_from_path(&mut st, &ok_bak, "pw_errada").unwrap_err();
        assert_eq!(e_bak_auth, "Senha incorreta ou arquivo alterado");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn m11_m12_alterar_senha_exige_atual_e_minimo_8_so_para_nova() {
        let dir = rtsp::private_dir().unwrap();
        let ds = vec![dev("Cam1", "10.0.0.1", 4)];
        // Cadastro antigo já cifrado com senha curta de 4 caracteres continua entrando
        save(&dir, &ds, "1234").unwrap();
        let ck_enc = classify_conf(read_conf(&dir).unwrap()).unwrap();
        let mut st = S { conf: dir.clone(), ..Default::default() };
        complete_login(&mut st, &ck_enc, "1234", "").unwrap();
        assert_eq!(st.pw, "1234");

        // Primeiro uso e legado exigem mínimo 8 caracteres
        let dir_new = rtsp::private_dir().unwrap();
        let mut st_new = S { conf: dir_new.clone(), ..Default::default() };
        assert!(complete_login(&mut st_new, &ConfKind::Absent, "1234567", "1234567").is_err());
        assert!(complete_login(&mut st_new, &ConfKind::Legacy(ds.clone()), "1234567", "1234567").is_err());
        complete_login(&mut st_new, &ConfKind::Absent, "12345678", "12345678").unwrap();
        let _ = std::fs::remove_dir_all(&dir_new);

        // Alterar senha exige senha atual e mínimo 8 caracteres na nova
        assert!(apply_new_pass(&mut st, "errada", "novasenha1", "novasenha1").is_err());
        assert_eq!(st.pw, "1234");
        assert!(apply_new_pass(&mut st, "1234", "curta77", "curta77").is_err());
        assert_eq!(st.pw, "1234");
        apply_new_pass(&mut st, "1234", "novasenha1", "novasenha1").unwrap();
        assert_eq!(st.pw, "novasenha1");
        let raw = read_conf(&dir).unwrap().unwrap();
        assert!(crypto::decrypt(&raw, "novasenha1").is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn b8_renomear_move_titles_e_excluir_remove_sem_sobrescrever_e_so_apos_save() {
        let dir = rtsp::private_dir().unwrap();
        let d1 = dev("Portao", "10.0.0.1", 4);
        let d2 = dev("Garagem", "10.0.0.2", 4);
        save(&dir, &[d1.clone(), d2.clone()], "senha1234").unwrap();
        rtsp::save_title(&dir, &d1, 1, "Entrada").unwrap();
        rtsp::save_title(&dir, &d2, 1, "Subsolo").unwrap();

        let mut st = S {
            conf: dir.clone(),
            devices: vec![d1.clone(), d2.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };

        // 1) Se o save falhar, .titles não é movido nem removido
        std::fs::remove_file(dir.join("devices.conf")).unwrap();
        std::fs::create_dir_all(dir.join("devices.conf")).unwrap();
        st.editing = Some(0);
        assert!(apply_save_form(&mut st, dev("PortaoNovo", "10.0.0.1", 4)).is_err());
        assert!(rtsp::titles_path(&dir, &d1).exists());
        assert!(!rtsp::titles_path(&dir, &dev("PortaoNovo", "10.0.0.1", 4)).exists());
        st.pending_delete = Some((0, d1.clone()));
        assert!(confirm_delete(&mut st, "").is_err());
        assert!(rtsp::titles_path(&dir, &d1).exists());

        // Restaura arquivo de cadastro válido
        std::fs::remove_dir(dir.join("devices.conf")).unwrap();
        save(&dir, &[d1.clone(), d2.clone()], "senha1234").unwrap();

        // 2) Renomear move .titles para o novo nome
        let d1_ren = dev("PortaoSul", "10.0.0.1", 4);
        st.editing = Some(0);
        apply_save_form(&mut st, d1_ren.clone()).unwrap();
        assert!(!rtsp::titles_path(&dir, &d1).exists());
        assert_eq!(rtsp::load_titles(&dir, &d1_ren).get(&1).map(String::as_str), Some("Entrada"));

        // 3) Recusa renomeação quando já existe .titles órfão no destino, sem alterar cadastro nem arquivos
        let d1_dest = dev("Existente", "10.0.0.1", 4);
        rtsp::save_title(&dir, &d1_dest, 1, "NaoSobrescrever").unwrap();
        let conf_before = std::fs::read(dir.join("devices.conf")).unwrap();
        st.editing = Some(0);
        assert!(apply_save_form(&mut st, d1_dest.clone()).is_err());
        assert_eq!(st.devices[0], d1_ren);
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), conf_before);
        assert_eq!(rtsp::load_titles(&dir, &d1_ren).get(&1).map(String::as_str), Some("Entrada"));
        assert_eq!(rtsp::load_titles(&dir, &d1_dest).get(&1).map(String::as_str), Some("NaoSobrescrever"));

        // 3b) Falha ao mover .titles mantém cadastro e títulos intactos
        let d1_fail = dev("PortaoFalha", "10.0.0.1", 4);
        st.editing = Some(0);
        assert!(
            apply_save_form_with(&mut st, d1_fail.clone(), |_, _| {
                Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "falha simulada"))
            })
            .is_err()
        );
        assert_eq!(st.devices[0], d1_ren);
        assert_eq!(std::fs::read(dir.join("devices.conf")).unwrap(), conf_before);
        assert_eq!(rtsp::load_titles(&dir, &d1_ren).get(&1).map(String::as_str), Some("Entrada"));
        assert!(!rtsp::titles_path(&dir, &d1_fail).exists());

        // 3c) Criar dispositivo novo com .titles órfão preserva títulos existentes
        st.editing = None;
        let d_orfao = dev("Existente", "10.0.0.9", 4);
        apply_save_form(&mut st, d_orfao.clone()).unwrap();
        assert_eq!(rtsp::load_titles(&dir, &d_orfao).get(&1).map(String::as_str), Some("NaoSobrescrever"));
        request_delete_target(&mut st, 2, "").unwrap();
        confirm_delete(&mut st, "").unwrap();

        // 4) Excluir remove .titles do dispositivo excluído e preserva o do outro
        request_delete_target(&mut st, 0, "").unwrap();
        confirm_delete(&mut st, "").unwrap();
        assert!(!rtsp::titles_path(&dir, &d1_ren).exists());
        assert_eq!(rtsp::load_titles(&dir, &d2).get(&1).map(String::as_str), Some("Subsolo"));

        // 5) Em conflito, excluir um dispositivo que compartilha .titles não apaga o .titles do outro
        let c1 = dev("Casa 1", "10.0.0.3", 4);
        let c2 = dev("Casa_1", "10.0.0.4", 4);
        save_write_raw(&dir, &[c1.clone(), c2.clone()], "senha1234").unwrap();
        rtsp::save_title(&dir, &c1, 1, "Compartilhado").unwrap();
        let mut st_c = S {
            conf: dir.clone(),
            devices: vec![c1.clone(), c2.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };
        request_delete_target(&mut st_c, 0, "").unwrap();
        confirm_delete(&mut st_c, "").unwrap();
        assert_eq!(rtsp::load_titles(&dir, &c2).get(&1).map(String::as_str), Some("Compartilhado"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn b10_fallback_rename_sem_sobrescrever_e_sem_destino_parcial() {
        let dir = rtsp::private_dir().unwrap();
        let dst = dir.join("devices.conf");

        // 1) hard_link não suportado -> publicação integral via rename do temporário sincronizado
        let created = copy_exclusive_bytes_no_replace_with(
            b"conteudo-migrado",
            &dst,
            &dir,
            |_, _| Err(std::io::Error::from(std::io::ErrorKind::Unsupported)),
        ).unwrap();
        assert!(created);
        assert_eq!(std::fs::read(&dst).unwrap(), b"conteudo-migrado");
        let sobras1 = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras1, "temporário não deve sobrar após publicação");

        // 2) Nunca sobrescreve arquivo já existente no caminho alternativo
        let created_again = copy_exclusive_bytes_no_replace_with(
            b"NAO_SOBRESCREVER",
            &dst,
            &dir,
            |_, _| Err(std::io::Error::from(std::io::ErrorKind::Unsupported)),
        ).unwrap();
        assert!(!created_again);
        assert_eq!(std::fs::read(&dst).unwrap(), b"conteudo-migrado");
        let sobras2 = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras2, "temporário não deve sobrar quando destino já existe");

        // 3) Em falha no rename, não deixa destino parcial nem temporário
        let dst_fail = dir.join("pasta_inexistente").join("devices.conf");
        let res = copy_exclusive_bytes_no_replace_with(
            b"nao-publicado",
            &dst_fail,
            &dir,
            |_, _| Err(std::io::Error::from(std::io::ErrorKind::Unsupported)),
        );
        assert!(res.is_err());
        assert!(!dst_fail.exists(), "falha não pode deixar destino parcial");
        let sobras3 = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras3, "temporário não deve sobrar após falha no rename");

        // 4) Destino criado em paralelo entre link_fn e publicação é preservado sem sobrescrever
        let dst_race = dir.join("devices_race.conf");
        let created_race = copy_exclusive_bytes_no_replace_with(
            b"NAO_SOBRESCREVER_RACE",
            &dst_race,
            &dir,
            |_, d| {
                std::fs::write(d, b"criado-em-paralelo").unwrap();
                Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
            },
        ).unwrap();
        assert!(!created_race);
        assert_eq!(std::fs::read(&dst_race).unwrap(), b"criado-em-paralelo");
        let sobras4 = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras4, "temporário não deve sobrar após corrida no destino");

        #[cfg(target_os = "linux")]
        {
            let rn_src1 = dir.join("rn_src1.tmp");
            let rn_src2 = dir.join("rn_src2.tmp");
            let rn_dst = dir.join("rn_dst.conf");
            std::fs::write(&rn_src1, b"primeiro").unwrap();
            std::fs::write(&rn_src2, b"segundo").unwrap();
            rename_noreplace(&rn_src1, &rn_dst).unwrap();
            assert!(!rn_src1.exists());
            assert_eq!(std::fs::read(&rn_dst).unwrap(), b"primeiro");
            let err = rename_noreplace(&rn_src2, &rn_dst).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
            assert_eq!(std::fs::read(&rn_dst).unwrap(), b"primeiro");
            assert_eq!(std::fs::read(&rn_src2).unwrap(), b"segundo");
            let nul_err = rename_noreplace(Path::new("a\0b"), &rn_dst).unwrap_err();
            assert_eq!(nul_err.kind(), std::io::ErrorKind::InvalidInput);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn titulos_compartilhados_por_inode_nao_apagam_nem_movem() {
        let dir = rtsp::private_dir().unwrap();
        let d_upper = dev("Casa", "10.0.0.1", 4);
        let d_lower = dev("casa", "10.0.0.2", 4);
        let d_unico = dev("Unico", "10.0.0.3", 4);
        save(&dir, &[d_upper.clone(), d_lower.clone(), d_unico.clone()], "senha1234").unwrap();

        // Simula FS case-insensitive (exFAT) via hard link entre Casa.titles e casa.titles
        rtsp::save_title(&dir, &d_upper, 1, "Portaria").unwrap();
        let p_upper = rtsp::titles_path(&dir, &d_upper);
        let p_lower = rtsp::titles_path(&dir, &d_lower);
        std::fs::hard_link(&p_upper, &p_lower).unwrap();
        rtsp::save_title(&dir, &d_unico, 1, "Garagem").unwrap();

        // 1) Renomear "Casa" -> "Matriz" não move o arquivo compartilhado com "casa"
        let d_matriz = dev("Matriz", "10.0.0.1", 4);
        let mut st = S {
            conf: dir.clone(),
            devices: vec![d_upper.clone(), d_lower.clone(), d_unico.clone()],
            pw: "senha1234".into(),
            editing: Some(0),
            ..Default::default()
        };
        apply_save_form(&mut st, d_matriz.clone()).unwrap();
        assert!(!rtsp::titles_path(&dir, &d_matriz).exists());
        assert_eq!(rtsp::load_titles(&dir, &d_lower).get(&1).map(String::as_str), Some("Portaria"));

        // 2) Excluir um dispositivo quando outro aponta para o mesmo inode (nomes diferentes mesmo sem case-fold) preserva o arquivo
        let d_a = dev("LojaA", "10.0.0.4", 4);
        let d_b = dev("LojaB", "10.0.0.5", 4);
        rtsp::save_title(&dir, &d_a, 1, "Caixa").unwrap();
        std::fs::hard_link(rtsp::titles_path(&dir, &d_a), rtsp::titles_path(&dir, &d_b)).unwrap();
        save(&dir, &[d_a.clone(), d_b.clone(), d_unico.clone()], "senha1234").unwrap();
        let mut st2 = S {
            conf: dir.clone(),
            devices: vec![d_a.clone(), d_b.clone(), d_unico.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };
        request_delete_target(&mut st2, 0, "").unwrap();
        confirm_delete(&mut st2, "").unwrap();
        assert!(rtsp::titles_path(&dir, &d_a).exists(), "arquivo compartilhado por inode não deve ser apagado");
        assert_eq!(rtsp::load_titles(&dir, &d_b).get(&1).map(String::as_str), Some("Caixa"));

        // 3) Exclusão normal (sem compartilhamento) continua apagando o .titles
        request_delete_target(&mut st2, 1, "").unwrap();
        confirm_delete(&mut st2, "").unwrap();
        assert!(!rtsp::titles_path(&dir, &d_unico).exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn salvar_titulo_recusa_arquivo_compartilhado_e_permite_separados() {
        let dir = rtsp::private_dir().unwrap();
        let d_upper = dev("Casa", "10.0.0.1", 4);
        let d_lower = dev("casa", "10.0.0.2", 4);
        let d_sep = dev("Separado", "10.0.0.3", 4);
        let d_novo = dev("SemArquivo", "10.0.0.4", 4);
        rtsp::save_title(&dir, &d_sep, 1, "OriginalSep").unwrap();

        let st = S {
            conf: dir.clone(),
            devices: vec![d_upper.clone(), d_lower.clone(), d_sep.clone(), d_novo.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };

        #[cfg(unix)]
        {
            rtsp::save_title(&dir, &d_upper, 1, "Portaria").unwrap();
            let p_upper = rtsp::titles_path(&dir, &d_upper);
            let p_lower = rtsp::titles_path(&dir, &d_lower);
            std::fs::hard_link(&p_upper, &p_lower).unwrap();
            let orig = std::fs::read(&p_upper).unwrap();

            let err0 = save_channel_title(&st, 0, 1, "Sobrescrito").unwrap_err();
            assert!(err0.contains("compartilhados") && err0.contains("\"casa\"") && err0.contains("renomear"), "{err0}");
            let err1 = save_channel_title(&st, 1, 2, "Sobrescrito2").unwrap_err();
            assert!(err1.contains("compartilhados") && err1.contains("\"Casa\"") && err1.contains("renomear"), "{err1}");
            assert_eq!(std::fs::read(&p_upper).unwrap(), orig);
            assert_eq!(std::fs::read(&p_lower).unwrap(), orig);
        }

        // Dispositivo com arquivo separado continua salvando
        save_channel_title(&st, 2, 1, "AtualizadoSep").unwrap();
        assert_eq!(rtsp::load_titles(&dir, &d_sep).get(&1).map(String::as_str), Some("AtualizadoSep"));

        // Dispositivo ainda sem arquivo .titles continua salvando
        save_channel_title(&st, 3, 1, "NovoTitulo").unwrap();
        assert_eq!(rtsp::load_titles(&dir, &d_novo).get(&1).map(String::as_str), Some("NovoTitulo"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn link_simbolico_titulos_compartilhados_recusa_salvar_e_preserva_ao_excluir() {
        let dir = rtsp::private_dir().unwrap();
        let d_a = dev("Alpha", "10.0.0.1", 4);
        let d_b = dev("Beta", "10.0.0.2", 4);
        save(&dir, &[d_a.clone(), d_b.clone()], "senha1234").unwrap();
        rtsp::save_title(&dir, &d_a, 1, "Portaria").unwrap();
        let p_a = rtsp::titles_path(&dir, &d_a);
        let p_b = rtsp::titles_path(&dir, &d_b);
        std::os::unix::fs::symlink(&p_a, &p_b).unwrap();
        let orig = std::fs::read(&p_a).unwrap();

        let mut st = S {
            conf: dir.clone(),
            devices: vec![d_a.clone(), d_b.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };

        let err_a = save_channel_title(&st, 0, 1, "SobrescritoA").unwrap_err();
        assert!(err_a.contains("compartilhados") && err_a.contains("\"Beta\""), "{err_a}");
        let err_b = save_channel_title(&st, 1, 2, "SobrescritoB").unwrap_err();
        assert!(err_b.contains("compartilhados") && err_b.contains("\"Alpha\""), "{err_b}");
        assert_eq!(std::fs::read(&p_a).unwrap(), orig);
        assert_eq!(std::fs::read(&p_b).unwrap(), orig);

        request_delete_target(&mut st, 0, "").unwrap();
        confirm_delete(&mut st, "").unwrap();
        assert!(p_a.exists() && p_b.exists(), "excluir A não pode apagar o arquivo usado por B");
        assert_eq!(std::fs::read(&p_a).unwrap(), orig);
        assert_eq!(std::fs::read(&p_b).unwrap(), orig);
        assert_eq!(rtsp::load_titles(&dir, &d_b).get(&1).map(String::as_str), Some("Portaria"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn b12_editing_fora_da_faixa_retorna_erro_sem_criar_item() {
        let dir = rtsp::private_dir().unwrap();
        let orig = vec![dev("Cam1", "10.0.0.1", 4)];
        save(&dir, &orig, "senha1234").unwrap();
        let mut st = S {
            conf: dir.clone(),
            devices: orig.clone(),
            pw: "senha1234".into(),
            editing: Some(5),
            ..Default::default()
        };
        assert!(apply_save_form(&mut st, dev("Fantasma", "10.0.0.9", 4)).is_err());
        // Salvar de novo com o formulário ainda aberto também não pode criar item
        assert!(apply_save_form(&mut st, dev("Fantasma", "10.0.0.9", 4)).is_err());
        assert_eq!(st.devices, orig);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn m6_b4_b6_b9_b11_w6_regras_auxiliares() {
        // M6: probe_all_with cancela entre lotes quando condição dispara
        let d16 = dev("DVR16", "10.0.0.1", 16);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let stop_flag = AtomicBool::new(false);
        let mut seen = Vec::new();
        let completed = probe_all_with(
            &d16,
            || stop_flag.load(SeqCst),
            |c| {
                calls.fetch_add(1, SeqCst);
                c <= 8
            },
            |c, _| {
                seen.push(c);
                stop_flag.store(true, SeqCst);
            },
        );
        assert!(!completed);
        assert_eq!(calls.load(SeqCst), 8, "segundo lote não deve iniciar após cancelamento");

        // B4: reachable_addrs tenta todos os endereços até encontrar um acessível
        let open_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let open_addr = open_listener.local_addr().unwrap();
        let closed_addr = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        assert!(reachable_addrs([closed_addr, open_addr], Duration::from_millis(200)));

        // B6: prune mantém só as 3 mais recentes com prefixo + 16 hex + .bak e preserva manuais
        let dir = rtsp::private_dir().unwrap();
        let keep_other = dir.join("outro.bak");
        let keep_empty = dir.join("devices.conf.before-import-.bak");
        let keep_manual = dir.join("devices.conf.before-import-original.bak");
        let keep_short = dir.join("devices.conf.before-import-00001.bak");
        let keep_nonhex = dir.join("devices.conf.before-import-0123456789abcdeg.bak");
        let keep_long = dir.join("devices.conf.before-import-0123456789abcdef0.bak");
        for p in [&keep_other, &keep_empty, &keep_manual, &keep_short, &keep_nonhex, &keep_long] {
            std::fs::write(p, b"manual").unwrap();
        }
        std::thread::sleep(Duration::from_millis(15));
        let mut created = Vec::new();
        for i in 1u64..=5 {
            let p = dir.join(format!("{BEFORE_IMPORT_PREFIX}{i:016x}{BEFORE_IMPORT_SUFFIX}"));
            std::fs::write(&p, format!("b{i}")).unwrap();
            std::thread::sleep(Duration::from_millis(15));
            created.push(p);
        }
        prune_before_import_backups(&dir, 3, created.last().map(PathBuf::as_path));
        assert_eq!(list_before_import_backups(&dir).len(), 3);
        assert!(keep_other.exists() && keep_empty.exists());
        assert!(keep_manual.exists(), "backup manual não pode ser apagado");
        assert!(keep_short.exists() && keep_nonhex.exists() && keep_long.exists());
        assert!(!created[0].exists() && !created[1].exists());
        assert!(created[2].exists() && created[3].exists() && created[4].exists());

        // B9: legado não-UTF-8 é rejeitado ANTES de copiar para conf/devices.conf
        let conf_b9 = rtsp::private_dir().unwrap();
        let bad_leg = dir.join("legado_win1252.conf");
        std::fs::write(&bad_leg, b"# name|type|ip|user|pass|max_channels\nPort\xe3o|dvr|1.2.3.4|u|p|4\n").unwrap();
        let err_b9 = migrate_from(&conf_b9, &bad_leg, None).unwrap_err();
        assert!(err_b9.contains("UTF-8"), "erro B9: {err_b9}");
        assert!(!conf_b9.join("devices.conf").exists(), "não deve copiar legado inválido para pasta de config");
        let _ = std::fs::remove_dir_all(&conf_b9);

        // B11: filtro compara host sem diferenciar maiúsculas
        let d_host = dev("Loja", "DVR.Local", 4);
        assert!(is_shown(&d_host, "dvr.local"));
        assert!(is_shown(&d_host, "DVR.LOCAL"));

        // W6: detecção de nomes reservados do Windows
        assert!(is_windows_reserved_stem("CON"));
        assert!(is_windows_reserved_stem("con.1"));
        assert!(is_windows_reserved_stem("lpt9"));
        assert!(!is_windows_reserved_stem("Console"));
        #[cfg(not(windows))]
        assert!(check_names(&[dev("Casa", "1.2.3.4", 4), dev("casa", "1.2.3.5", 4)]).is_ok());
        #[cfg(windows)]
        {
            assert!(check_names(&[dev("Casa", "1.2.3.4", 4), dev("casa", "1.2.3.5", 4)]).is_err());
            assert!(check_names(&[dev("CON", "1.2.3.4", 4)]).is_err());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn b8_migracao_cache_legado_unica_nao_ressuscita_titulos() {
        let conf = rtsp::private_dir().unwrap();
        let old_cache = rtsp::private_dir().unwrap();
        let no_legacy = conf.join("nao-existe-legacy.conf");
        let partial = conf.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));

        let d_casa = dev("Casa", "10.0.0.1", 4);
        let d_loja = dev("Loja", "10.0.0.2", 4);
        let d_matriz = dev("Matriz", "10.0.0.1", 4);

        let old_casa = rtsp::titles_path(&old_cache, &d_casa);
        let old_loja = rtsp::titles_path(&old_cache, &d_loja);
        std::fs::write(&old_casa, "1|Portaria\n").unwrap();
        std::fs::write(&old_loja, "1|Caixa\n").unwrap();

        // Diretório com sufixo .titles não é título e não impede o marcador
        let dir_titles = old_cache.join("Quebrado.titles");
        std::fs::create_dir_all(&dir_titles).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            use std::os::unix::fs::PermissionsExt;

            // Falha real determinística: link simbólico pendente
            let d_pend = dev("Pendente", "10.0.0.3", 4);
            let pend_target = old_cache.join("alvo_pendente.txt");
            let old_pend = rtsp::titles_path(&old_cache, &d_pend);
            std::os::unix::fs::symlink(&pend_target, &old_pend).unwrap();

            // Nomes com quebra de linha e não UTF-8 não corrompem a lista .parcial
            let weird_nl = old_cache.join("com\nquebra.titles");
            let weird_raw = old_cache.join(std::ffi::OsStr::from_bytes(b"nao_utf8_\xff.titles"));
            std::fs::write(&weird_nl, "1|NL\n").unwrap();
            std::fs::write(&weird_raw, "1|RAW\n").unwrap();

            // 1ª abertura: falha real em Pendente impede marcador e grava .parcial (0600) com nomes já tratados
            migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
            assert!(!conf.join(TITLES_MIGRATED_MARKER).exists(), "marcador não deve ser gravado com falha parcial");
            assert!(partial.exists(), "progresso parcial deve ser registrado");
            assert_eq!(std::fs::metadata(&partial).unwrap().permissions().mode() & 0o777, 0o600);
            assert_eq!(rtsp::load_titles(&conf, &d_casa).get(&1).map(String::as_str), Some("Portaria"));
            assert_eq!(rtsp::load_titles(&conf, &d_loja).get(&1).map(String::as_str), Some("Caixa"));
            assert!(!conf.join("Quebrado.titles").exists(), "diretório .titles deve ser ignorado");

            // Entre a 1ª migração incompleta e a 2ª abertura: renomeia Casa -> Matriz, exclui Loja e apaga os nomes especiais
            save(&conf, &[d_casa.clone(), d_loja.clone()], "senha1234").unwrap();
            let mut st = S {
                conf: conf.clone(),
                devices: vec![d_casa.clone(), d_loja.clone()],
                pw: "senha1234".into(),
                editing: Some(0),
                ..Default::default()
            };
            apply_save_form(&mut st, d_matriz.clone()).unwrap();
            request_delete_target(&mut st, 1, "").unwrap();
            confirm_delete(&mut st, "").unwrap();
            std::fs::remove_file(conf.join("com\nquebra.titles")).unwrap();
            std::fs::remove_file(conf.join(std::ffi::OsStr::from_bytes(b"nao_utf8_\xff.titles"))).unwrap();

            // 2ª abertura (falha ainda ativa): não restaura Loja, Casa nem os nomes especiais
            migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
            assert!(!conf.join(TITLES_MIGRATED_MARKER).exists());
            assert!(!rtsp::titles_path(&conf, &d_loja).exists(), "Loja.titles excluído não pode voltar");
            assert!(!rtsp::titles_path(&conf, &d_casa).exists(), "Casa.titles renomeado não pode voltar");
            assert!(!conf.join("com\nquebra.titles").exists());
            assert!(!conf.join(std::ffi::OsStr::from_bytes(b"nao_utf8_\xff.titles")).exists());

            // Quando a falha some (link simbólico passa a apontar para arquivo regular), copia Pendente,
            // grava marcador (mesmo com diretório Quebrado.titles presente) e apaga .parcial
            std::fs::write(&pend_target, "1|Fundo\n").unwrap();
            migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
            assert!(conf.join(TITLES_MIGRATED_MARKER).exists(), "diretório .titles não deve impedir marcador");
            assert!(!partial.exists(), ".parcial deve ser apagado após concluir");
            assert_eq!(rtsp::load_titles(&conf, &d_pend).get(&1).map(String::as_str), Some("Fundo"));
            assert!(!rtsp::titles_path(&conf, &d_loja).exists());
            assert!(!rtsp::titles_path(&conf, &d_casa).exists());
            assert_eq!(rtsp::load_titles(&conf, &d_matriz).get(&1).map(String::as_str), Some("Portaria"));
        }

        #[cfg(not(unix))]
        {
            // Migração com diretório .titles presente conclui normalmente e grava marcador
            migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
            assert!(conf.join(TITLES_MIGRATED_MARKER).exists());
            assert!(!partial.exists());
            assert_eq!(rtsp::load_titles(&conf, &d_casa).get(&1).map(String::as_str), Some("Portaria"));
            assert_eq!(rtsp::load_titles(&conf, &d_loja).get(&1).map(String::as_str), Some("Caixa"));

            save(&conf, &[d_casa.clone(), d_loja.clone()], "senha1234").unwrap();
            let mut st = S {
                conf: conf.clone(),
                devices: vec![d_casa.clone(), d_loja.clone()],
                pw: "senha1234".into(),
                editing: Some(0),
                ..Default::default()
            };
            apply_save_form(&mut st, d_matriz.clone()).unwrap();
            request_delete_target(&mut st, 1, "").unwrap();
            confirm_delete(&mut st, "").unwrap();
        }

        // Reinicialização (nova chamada a migrate_from com marcador presente) não ressuscita títulos antigos
        migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
        assert!(!rtsp::titles_path(&conf, &d_casa).exists(), "título renomeado não pode voltar");
        assert!(!rtsp::titles_path(&conf, &d_loja).exists(), "título excluído não pode voltar");
        assert_eq!(rtsp::load_titles(&conf, &d_matriz).get(&1).map(String::as_str), Some("Portaria"));
        assert!(old_casa.exists() && old_loja.exists(), "arquivos legados continuam preservados");

        let _ = std::fs::remove_dir_all(&conf);
        let _ = std::fs::remove_dir_all(&old_cache);
    }

    #[test]
    fn migracao_titulos_falha_progresso_bloqueia_e_preserva_aviso_legado() {
        let leg_txt = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCasa|dvr|10.0.0.1|u|p|4|554|dahua\n";

        // 1) Diretório não vazio no caminho do .parcial devolve Err, não copia devices.conf;
        //    após remover o obstáculo a abertura conclui e devolve Ok(Some(caminho)).
        let conf = rtsp::private_dir().unwrap();
        let old_cache = rtsp::private_dir().unwrap();
        let src_dir = rtsp::private_dir().unwrap();
        let legacy = src_dir.join("devices.conf");
        std::fs::write(&legacy, leg_txt).unwrap();
        let d_casa = dev("Casa", "10.0.0.1", 4);
        std::fs::write(rtsp::titles_path(&old_cache, &d_casa), "1|Portaria\n").unwrap();

        let partial = conf.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));
        std::fs::create_dir_all(&partial).unwrap();
        std::fs::write(partial.join("obstaculo"), b"x").unwrap();

        assert!(read_partial_migrated(&partial).is_err());
        assert!(write_partial_migrated(&conf, &partial, &std::collections::BTreeSet::from(["Casa.titles".into()])).is_err());
        assert!(migrate_from(&conf, &legacy, Some(&old_cache)).is_err());
        assert!(!conf.join("devices.conf").exists(), "não deve copiar devices.conf quando títulos falham");

        std::fs::remove_dir_all(&partial).unwrap();
        let migrated = migrate_from(&conf, &legacy, Some(&old_cache)).unwrap();
        let expected_leg = std::fs::canonicalize(&legacy).unwrap_or_else(|_| legacy.clone());
        assert_eq!(migrated, Some(expected_leg));
        assert!(conf.join("devices.conf").exists());
        assert!(conf.join(TITLES_MIGRATED_MARKER).exists());
        assert_eq!(rtsp::load_titles(&conf, &d_casa).get(&1).map(String::as_str), Some("Portaria"));

        let _ = std::fs::remove_dir_all(&conf);
        let _ = std::fs::remove_dir_all(&old_cache);
        let _ = std::fs::remove_dir_all(&src_dir);

        // 2) .parcial ilegível (conteúdo não UTF-8) devolve Err e não copia devices.conf
        let conf2 = rtsp::private_dir().unwrap();
        let old2 = rtsp::private_dir().unwrap();
        let src2 = rtsp::private_dir().unwrap();
        let leg2 = src2.join("devices.conf");
        std::fs::write(&leg2, leg_txt).unwrap();
        std::fs::write(rtsp::titles_path(&old2, &d_casa), "1|Portaria\n").unwrap();
        let partial2 = conf2.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));
        std::fs::write(&partial2, [0xffu8, 0xfe, 0xfd]).unwrap();
        assert!(read_partial_migrated(&partial2).is_err());
        assert!(migrate_from(&conf2, &leg2, Some(&old2)).is_err());
        assert!(!conf2.join("devices.conf").exists());
        let _ = std::fs::remove_dir_all(&conf2);
        let _ = std::fs::remove_dir_all(&old2);
        let _ = std::fs::remove_dir_all(&src2);

        // 3) Falha ao gravar .parcial (e ao gravar marcador sem progresso salvo) devolve Err;
        //    na próxima abertura cópias já existentes são reconhecidas e registradas.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let d_pend = dev("Pendente", "10.0.0.3", 4);

            // 3a) Falha parcial com .parcial impossível de gravar
            let conf3 = rtsp::private_dir().unwrap();
            let old3 = rtsp::private_dir().unwrap();
            let src3 = rtsp::private_dir().unwrap();
            let leg3 = src3.join("devices.conf");
            std::fs::write(&leg3, leg_txt).unwrap();
            std::fs::write(rtsp::titles_path(&old3, &d_casa), "1|Portaria\n").unwrap();
            std::fs::write(rtsp::titles_path(&conf3, &d_casa), "1|Portaria\n").unwrap();
            std::os::unix::fs::symlink(old3.join("inexistente"), rtsp::titles_path(&old3, &d_pend)).unwrap();

            std::fs::set_permissions(&conf3, std::fs::Permissions::from_mode(0o555)).unwrap();
            assert!(migrate_from(&conf3, &leg3, Some(&old3)).is_err());
            std::fs::set_permissions(&conf3, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(!conf3.join("devices.conf").exists());

            let mig3 = migrate_from(&conf3, &leg3, Some(&old3)).unwrap();
            assert_eq!(mig3, Some(std::fs::canonicalize(&leg3).unwrap_or_else(|_| leg3.clone())));
            assert!(conf3.join("devices.conf").exists());
            let done3 = read_partial_migrated(&conf3.join(format!("{TITLES_MIGRATED_MARKER}.parcial"))).unwrap();
            assert!(done3.contains("Casa.titles"), "cópia existente deve ser registrada: {done3:?}");
            let _ = std::fs::remove_dir_all(&conf3);
            let _ = std::fs::remove_dir_all(&old3);
            let _ = std::fs::remove_dir_all(&src3);

            // 3b) Tudo copiado, mas falha ao gravar marcador e .parcial
            let conf4 = rtsp::private_dir().unwrap();
            let old4 = rtsp::private_dir().unwrap();
            let src4 = rtsp::private_dir().unwrap();
            let leg4 = src4.join("devices.conf");
            std::fs::write(&leg4, leg_txt).unwrap();
            std::fs::write(rtsp::titles_path(&old4, &d_casa), "1|Portaria\n").unwrap();
            std::fs::write(rtsp::titles_path(&conf4, &d_casa), "1|Portaria\n").unwrap();

            std::fs::set_permissions(&conf4, std::fs::Permissions::from_mode(0o555)).unwrap();
            assert!(migrate_from(&conf4, &leg4, Some(&old4)).is_err());
            std::fs::set_permissions(&conf4, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(!conf4.join("devices.conf").exists());

            let mig4 = migrate_from(&conf4, &leg4, Some(&old4)).unwrap();
            assert_eq!(mig4, Some(std::fs::canonicalize(&leg4).unwrap_or_else(|_| leg4.clone())));
            assert!(conf4.join("devices.conf").exists());
            assert!(conf4.join(TITLES_MIGRATED_MARKER).exists());
            let _ = std::fs::remove_dir_all(&conf4);
            let _ = std::fs::remove_dir_all(&old4);
            let _ = std::fs::remove_dir_all(&src4);
        }
    }

    #[test]
    fn m6_sessoes_externas_pausam_monitor_e_decrementam_em_saida_e_falha() {
        let sh: Sh = Arc::new(Mutex::new(S::default()));
        assert!(!monitor_paused(&sh.lock().unwrap()));

        // Múltiplas sessões externas mantêm o monitor pausado até todas encerrarem
        let g1 = ExtVideoGuard::acquire(&sh);
        let g2 = ExtVideoGuard::acquire(&sh);
        assert_eq!(sh.lock().unwrap().ext_video_open, 2);
        assert!(monitor_paused(&sh.lock().unwrap()));
        drop(g1);
        assert_eq!(sh.lock().unwrap().ext_video_open, 1);
        assert!(monitor_paused(&sh.lock().unwrap()));

        // Thread aguardando na Condvar acorda quando última sessão externa fecha
        let sh_w = sh.clone();
        let woke = Arc::new(AtomicBool::new(false));
        let woke_t = woke.clone();
        let waiter = std::thread::spawn(move || {
            let mut s = sh_w.lock().unwrap();
            while monitor_paused(&s) {
                s = monitor_cv().wait(s).unwrap();
            }
            woke_t.store(true, SeqCst);
        });
        std::thread::sleep(Duration::from_millis(30));
        assert!(!woke.load(SeqCst));
        drop(g2);
        waiter.join().unwrap();
        assert!(woke.load(SeqCst));
        assert_eq!(sh.lock().unwrap().ext_video_open, 0);

        // Falha ao iniciar mpv decrementa imediatamente; saída normal decrementa ao sair
        #[cfg(unix)]
        {
            let reg = Arc::new(proc::Registry::new());
            let g_fail = ExtVideoGuard::acquire(&sh);
            let res = rtsp::spawn_mpv_prepared_in(
                reg.clone(),
                "/bin/nonexistent-mpv-binary",
                || Ok((None, Vec::new())),
                None,
                Some(Box::new(move || drop(g_fail))),
                None,
            );
            assert!(res.is_err());
            assert_eq!(sh.lock().unwrap().ext_video_open, 0, "falha ao iniciar deve decrementar");

            let g_ok = ExtVideoGuard::acquire(&sh);
            assert_eq!(sh.lock().unwrap().ext_video_open, 1);
            let h = rtsp::spawn_mpv_prepared_in(
                reg,
                "true",
                || Ok((None, Vec::new())),
                None,
                Some(Box::new(move || drop(g_ok))),
                None,
            )
            .unwrap();
            h.join().unwrap();
            assert_eq!(sh.lock().unwrap().ext_video_open, 0, "saída normal deve decrementar");
        }
    }

    #[test]
    fn origem_legado_persistida_sobrevive_reabertura_e_some_apos_aviso() {
        let leg_a = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCasa|dvr|10.0.0.1|u|p|4|554|dahua\n";
        let leg_b = "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nOutro|dvr|10.0.0.2|u|p|4|554|dahua\n";

        let conf = rtsp::private_dir().unwrap();
        let dir_orig = rtsp::private_dir().unwrap();
        let dir_other = rtsp::private_dir().unwrap();

        #[cfg(unix)]
        let orig_path = {
            use std::os::unix::ffi::OsStrExt;
            let sub = dir_orig.join(std::ffi::OsStr::from_bytes(b"pasta_\xff_legado"));
            std::fs::create_dir_all(&sub).unwrap();
            sub.join("devices.conf")
        };
        #[cfg(not(unix))]
        let orig_path = dir_orig.join("devices.conf");

        std::fs::write(&orig_path, leg_a).unwrap();
        let orig_canon = std::fs::canonicalize(&orig_path).unwrap_or_else(|_| orig_path.clone());

        let other_path = dir_other.join("devices.conf");
        std::fs::write(&other_path, leg_b).unwrap();

        // 1) Migra da pasta original e grava registro privado .legado-origem
        let mig = migrate_from(&conf, &orig_path, None).unwrap();
        assert_eq!(mig, Some(orig_canon.clone()));
        assert!(conf.join(LEGACY_ORIGIN_FILE).is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(conf.join(LEGACY_ORIGIN_FILE)).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        // 2) Reabrir de outra pasta (sem devices.conf) recupera o caminho original
        let kind_leg = classify_conf(read_conf(&conf).unwrap()).unwrap();
        let absent_cwd = dir_other.join("inexistente.conf");
        assert_eq!(
            resolve_legacy_plain_path(&conf, &kind_leg, &absent_cwd).unwrap(),
            Some(orig_canon.clone())
        );

        // 3) Outra pasta com devices.conf diferente não muda o caminho registrado
        assert_eq!(
            resolve_legacy_plain_path(&conf, &kind_leg, &other_path).unwrap(),
            Some(orig_canon.clone())
        );

        // 4) Queda depois de cifrar e antes do aviso: cadastro já cifrado ainda recupera o aviso
        let mut st = S {
            conf: conf.clone(),
            legacy_plain_path: Some(orig_canon.clone()),
            ..Default::default()
        };
        complete_login(&mut st, &kind_leg, "senha1234", "senha1234").unwrap();
        assert!(!st.legacy_unencrypted);
        assert!(conf.join(LEGACY_ORIGIN_FILE).exists(), "registro só some ao mostrar aviso");

        let kind_enc = classify_conf(read_conf(&conf).unwrap()).unwrap();
        assert!(matches!(kind_enc, ConfKind::Encrypted(_)));
        let recovered = resolve_legacy_plain_path(&conf, &kind_enc, &other_path).unwrap();
        assert_eq!(recovered, Some(orig_canon.clone()));

        // 5) Retirar o caminho da memória não apaga o registro; a etapa final apaga
        st.legacy_plain_path = recovered;
        assert_eq!(take_legacy_notice(&mut st), Some(orig_canon.clone()));
        assert!(st.legacy_plain_path.is_none());
        assert!(conf.join(LEGACY_ORIGIN_FILE).exists(), "retirar da memória não deve apagar o registro");
        assert_eq!(
            resolve_legacy_plain_path(&conf, &kind_enc, &other_path).unwrap(),
            Some(orig_canon.clone()),
            "reabertura antes do fim do aviso ainda deve recuperar a origem"
        );
        remove_legacy_origin(&conf);
        assert!(!conf.join(LEGACY_ORIGIN_FILE).exists(), "etapa final deve apagar o registro");
        assert_eq!(resolve_legacy_plain_path(&conf, &kind_enc, &other_path).unwrap(), None);

        // 6) Se a origem registrada não existe mais, não avisa e apaga o registro
        let gone_path = dir_orig.join("removido.conf");
        write_legacy_origin(&conf, &gone_path).unwrap();
        assert_eq!(resolve_legacy_plain_path(&conf, &kind_enc, &other_path).unwrap(), None);
        assert!(!conf.join(LEGACY_ORIGIN_FILE).exists());

        // 7) Sem registro (versão anterior): só deduz pela pasta atual se os bytes forem iguais,
        //    grava o registro e sobrevive a cifrar e reabrir de outra pasta
        let conf_old = rtsp::private_dir().unwrap();
        std::fs::write(conf_old.join("devices.conf"), leg_a).unwrap();
        let kind_old = classify_conf(read_conf(&conf_old).unwrap()).unwrap();
        assert_eq!(
            resolve_legacy_plain_path(&conf_old, &kind_old, &other_path).unwrap(),
            None,
            "bytes diferentes não devem deduzir origem"
        );
        assert!(!conf_old.join(LEGACY_ORIGIN_FILE).exists());
        assert_eq!(
            resolve_legacy_plain_path(&conf_old, &kind_old, &orig_path).unwrap(),
            Some(orig_canon.clone()),
            "bytes iguais devem deduzir origem"
        );
        assert!(conf_old.join(LEGACY_ORIGIN_FILE).is_file(), "resolver cópia idêntica deve criar registro");
        let mut st_old = S {
            conf: conf_old.clone(),
            ..Default::default()
        };
        complete_login(&mut st_old, &kind_old, "senha1234", "senha1234").unwrap();
        let kind_old_enc = classify_conf(read_conf(&conf_old).unwrap()).unwrap();
        assert!(matches!(kind_old_enc, ConfKind::Encrypted(_)));
        assert_eq!(
            resolve_legacy_plain_path(&conf_old, &kind_old_enc, &other_path).unwrap(),
            Some(orig_canon.clone()),
            "após cifrar e reabrir de outra pasta, origem ainda deve ser devolvida"
        );
        remove_legacy_origin(&conf_old);

        // 8) Erro de leitura no registro (ex: diretório) devolve Err
        std::fs::create_dir_all(conf_old.join(LEGACY_ORIGIN_FILE)).unwrap();
        assert!(resolve_legacy_plain_path(&conf_old, &kind_old, &orig_path).is_err());

        // 9) Registro impossível de gravar devolve Err e não copia devices.conf
        let conf_err = rtsp::private_dir().unwrap();
        std::fs::create_dir_all(conf_err.join(LEGACY_ORIGIN_FILE)).unwrap();
        assert!(migrate_from(&conf_err, &orig_path, None).is_err());
        assert!(!conf_err.join("devices.conf").exists(), "não deve copiar quando falha gravar registro");

        let _ = std::fs::remove_dir_all(&conf);
        let _ = std::fs::remove_dir_all(&conf_old);
        let _ = std::fs::remove_dir_all(&conf_err);
        let _ = std::fs::remove_dir_all(&dir_orig);
        let _ = std::fs::remove_dir_all(&dir_other);
    }

    #[cfg(unix)]
    #[test]
    fn link_simbolico_titulos_sem_compartilhamento_move_reverte_e_remove_preservando_alvo() {
        let conf = rtsp::private_dir().unwrap();
        let ext_dir = rtsp::private_dir().unwrap();
        let target_file = ext_dir.join("titulos_reais.txt");
        let target_bytes = b"1|Portaria\n2|Garagem\n";
        std::fs::write(&target_file, target_bytes).unwrap();

        let d_casa = dev("Casa", "10.0.0.1", 4);
        let d_loja = dev("Loja", "10.0.0.1", 4);
        save(&conf, std::slice::from_ref(&d_casa), "senha1234").unwrap();
        let p_casa = rtsp::titles_path(&conf, &d_casa);
        let p_loja = rtsp::titles_path(&conf, &d_loja);
        std::os::unix::fs::symlink(&target_file, &p_casa).unwrap();

        // 1) Falha ao salvar devolve o link ao nome antigo e preserva o alvo
        let mut st_fail = S {
            conf: conf.clone(),
            devices: vec![d_casa.clone()],
            pw: "senha1234".into(),
            editing: Some(0),
            ..Default::default()
        };
        let conf_file = conf.join("devices.conf");
        std::fs::remove_file(&conf_file).unwrap();
        std::fs::create_dir_all(&conf_file).unwrap();
        assert!(apply_save_form(&mut st_fail, d_loja.clone()).is_err());
        assert!(std::fs::symlink_metadata(&p_casa).unwrap().file_type().is_symlink());
        assert!(std::fs::symlink_metadata(&p_loja).is_err());
        assert_eq!(std::fs::read(&target_file).unwrap(), target_bytes);
        std::fs::remove_dir_all(&conf_file).unwrap();
        save(&conf, std::slice::from_ref(&d_casa), "senha1234").unwrap();

        // 2) Renomear para Loja move a entrada do link e não sobra Casa.titles
        let mut st = S {
            conf: conf.clone(),
            devices: vec![d_casa.clone()],
            pw: "senha1234".into(),
            editing: Some(0),
            ..Default::default()
        };
        apply_save_form(&mut st, d_loja.clone()).unwrap();
        assert!(std::fs::symlink_metadata(&p_casa).is_err(), "Casa.titles não deve sobrar");
        assert!(std::fs::symlink_metadata(&p_loja).unwrap().file_type().is_symlink());
        assert_eq!(rtsp::load_titles(&conf, &d_loja).get(&1).map(String::as_str), Some("Portaria"));
        assert_eq!(std::fs::read(&target_file).unwrap(), target_bytes);

        // 3) Excluir Loja remove só o link e preserva o alvo
        request_delete_target(&mut st, 0, "").unwrap();
        confirm_delete(&mut st, "").unwrap();
        assert!(std::fs::symlink_metadata(&p_loja).is_err(), "link Loja.titles deve ser removido");
        assert_eq!(std::fs::read(&target_file).unwrap(), target_bytes, "alvo deve permanecer intacto");

        let _ = std::fs::remove_dir_all(&conf);
        let _ = std::fs::remove_dir_all(&ext_dir);
    }

    #[test]
    fn migracao_titulos_cache_ilegivel_nao_ressuscita_excluido_ou_renomeado() {
        let d_casa = dev("Casa", "10.0.0.1", 4);
        let d_loja = dev("Loja", "10.0.0.2", 4);
        let d_matriz = dev("Matriz", "10.0.0.1", 4);
        let no_legacy = PathBuf::from("/tmp/skald-inexistente-legado.conf");

        // 1) Excluir com cache antigo ilegível (arquivo comum no lugar da pasta):
        //    não bloqueia abertura; ao tornar legível, Casa.titles não volta e Loja.titles ainda migra.
        let conf = rtsp::private_dir().unwrap();
        let cache_parent = rtsp::private_dir().unwrap();
        let old_cache = cache_parent.join("cameras");
        std::fs::write(&old_cache, b"bloqueado").unwrap();
        save(&conf, &[d_casa.clone(), d_loja.clone()], "senha1234").unwrap();

        migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
        assert!(!conf.join(TITLES_MIGRATED_MARKER).exists());

        let mut st = S {
            conf: conf.clone(),
            devices: vec![d_casa.clone(), d_loja.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };
        request_delete_target(&mut st, 0, "").unwrap();
        confirm_delete(&mut st, "").unwrap();

        // Torna cache antigo legível com Casa.titles e Loja.titles
        std::fs::remove_file(&old_cache).unwrap();
        std::fs::create_dir_all(&old_cache).unwrap();
        std::fs::write(rtsp::titles_path(&old_cache, &d_casa), "1|Portaria\n").unwrap();
        std::fs::write(rtsp::titles_path(&old_cache, &d_loja), "1|Caixa\n").unwrap();

        migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
        assert!(!rtsp::titles_path(&conf, &d_casa).exists(), "Casa.titles excluído não pode voltar");
        assert_eq!(rtsp::load_titles(&conf, &d_loja).get(&1).map(String::as_str), Some("Caixa"));
        assert!(conf.join(TITLES_MIGRATED_MARKER).exists());

        // 2) Cache antigo ilegível recusa renomear (Casa -> Matriz) sem alterar nada;
        //    edição sem trocar nome do arquivo de títulos funciona; cache inexistente permite;
        //    títulos já na pasta de configuração permitem; após corrigir cache e migrar,
        //    renomear funciona e Matriz recebe os títulos.
        let conf2 = rtsp::private_dir().unwrap();
        let old_file2 = cache_parent.join("cameras_ren");
        std::fs::write(&old_file2, b"bloqueado").unwrap();
        save(&conf2, &[d_casa.clone(), d_loja.clone()], "senha1234").unwrap();
        migrate_from(&conf2, &no_legacy, Some(&old_file2)).unwrap();
        let conf2_before = std::fs::read(conf2.join("devices.conf")).unwrap();

        let mut st2 = S {
            conf: conf2.clone(),
            legacy_titles_cache: Some(old_file2.clone()),
            devices: vec![d_casa.clone(), d_loja.clone()],
            pw: "senha1234".into(),
            editing: Some(0),
            ..Default::default()
        };
        let err_ren = apply_save_form(&mut st2, d_matriz.clone()).unwrap_err();
        assert!(
            err_ren.contains(&old_file2.display().to_string()),
            "mensagem deve citar o caminho do cache antigo: {err_ren}"
        );
        assert_eq!(st2.devices[0], d_casa, "dispositivo não deve mudar quando renomeação é recusada");
        assert_eq!(st2.editing, Some(0));
        assert_eq!(std::fs::read(conf2.join("devices.conf")).unwrap(), conf2_before);
        assert!(!conf2.join(format!("{TITLES_MIGRATED_MARKER}.parcial")).exists());

        // Edição sem mudar o nome do arquivo de títulos funciona mesmo com cache ilegível
        let d_casa_ip = dev("Casa", "10.0.0.99", 4);
        apply_save_form(&mut st2, d_casa_ip.clone()).unwrap();
        assert_eq!(st2.devices[0], d_casa_ip);

        // Cache inexistente permite renomear
        let conf_absent = rtsp::private_dir().unwrap();
        save(&conf_absent, std::slice::from_ref(&d_casa), "senha1234").unwrap();
        let mut st_absent = S {
            conf: conf_absent.clone(),
            legacy_titles_cache: Some(cache_parent.join("cache_inexistente")),
            devices: vec![d_casa.clone()],
            pw: "senha1234".into(),
            editing: Some(0),
            ..Default::default()
        };
        apply_save_form(&mut st_absent, d_matriz.clone()).unwrap();
        assert_eq!(st_absent.devices[0], d_matriz);

        // Se o arquivo de títulos já existe na pasta de configuração, renomear funciona e move
        let conf_local = rtsp::private_dir().unwrap();
        save(&conf_local, std::slice::from_ref(&d_casa), "senha1234").unwrap();
        std::fs::write(rtsp::titles_path(&conf_local, &d_casa), "1|Local\n").unwrap();
        let mut st_local = S {
            conf: conf_local.clone(),
            legacy_titles_cache: Some(old_file2.clone()),
            devices: vec![d_casa.clone()],
            pw: "senha1234".into(),
            editing: Some(0),
            ..Default::default()
        };
        apply_save_form(&mut st_local, d_matriz.clone()).unwrap();
        assert_eq!(rtsp::load_titles(&conf_local, &d_matriz).get(&1).map(String::as_str), Some("Local"));

        // Após tornar cache legível e migrar, renomear funciona e Matriz recebe os títulos
        std::fs::remove_file(&old_file2).unwrap();
        std::fs::create_dir_all(&old_file2).unwrap();
        std::fs::write(rtsp::titles_path(&old_file2, &d_casa), "1|Portaria\n").unwrap();
        std::fs::write(rtsp::titles_path(&old_file2, &d_loja), "1|Caixa\n").unwrap();

        migrate_from(&conf2, &no_legacy, Some(&old_file2)).unwrap();
        assert!(conf2.join(TITLES_MIGRATED_MARKER).exists());
        st2.editing = Some(0);
        apply_save_form(&mut st2, d_matriz.clone()).unwrap();
        assert!(!rtsp::titles_path(&conf2, &d_casa).exists(), "Casa.titles renomeado não deve sobrar");
        assert_eq!(rtsp::load_titles(&conf2, &d_matriz).get(&1).map(String::as_str), Some("Portaria"));
        assert_eq!(rtsp::load_titles(&conf2, &d_loja).get(&1).map(String::as_str), Some("Caixa"));

        let _ = std::fs::remove_dir_all(&conf_absent);
        let _ = std::fs::remove_dir_all(&conf_local);

        // 3) Importação substituindo a lista também registra nomes removidos e preserva mantidos
        let conf3 = rtsp::private_dir().unwrap();
        save(&conf3, &[d_casa.clone(), d_loja.clone()], "senha1234").unwrap();
        let mut st3 = S {
            conf: conf3.clone(),
            devices: vec![d_casa.clone(), d_loja.clone()],
            pw: "senha1234".into(),
            pending_import: Some(vec![d_loja.clone()]),
            ..Default::default()
        };
        commit_import(&mut st3).unwrap();
        migrate_from(&conf3, &no_legacy, Some(&old_cache)).unwrap();
        assert!(!rtsp::titles_path(&conf3, &d_casa).exists(), "Casa.titles removido por import não pode voltar");
        assert_eq!(rtsp::load_titles(&conf3, &d_loja).get(&1).map(String::as_str), Some("Caixa"));

        // 4) Falha ao registrar em .titles-migrated.parcial recusa exclusão e não altera nada
        let conf4 = rtsp::private_dir().unwrap();
        save(&conf4, &[d_casa.clone(), d_loja.clone()], "senha1234").unwrap();
        let partial4 = conf4.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));
        std::fs::create_dir_all(&partial4).unwrap();
        std::fs::write(partial4.join("trava"), b"x").unwrap();
        let mut st4 = S {
            conf: conf4.clone(),
            devices: vec![d_casa.clone(), d_loja.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };
        request_delete_target(&mut st4, 0, "").unwrap();
        assert!(confirm_delete(&mut st4, "").is_err());
        assert_eq!(st4.devices.len(), 2, "dispositivo não deve ser excluído quando falha o registro");

        // 5) Falha ao salvar desfaz registro em .titles-migrated.parcial
        std::fs::remove_dir_all(&partial4).unwrap();
        std::fs::remove_file(conf4.join("devices.conf")).unwrap();
        std::fs::create_dir_all(conf4.join("devices.conf")).unwrap();
        assert!(confirm_delete(&mut st4, "").is_err());
        assert!(!partial4.exists(), "registro parcial deve ser desfeito se o salvamento falhar");

        // 6) Não registra nome ainda usado por outro dispositivo que permanece no cadastro
        let conf5 = rtsp::private_dir().unwrap();
        let d_c1 = dev("Casa!", "10.0.0.1", 4);
        let d_c2 = dev("Casa?", "10.0.0.2", 4);
        save_write_raw(&conf5, &[d_c1.clone(), d_c2.clone()], "senha1234").unwrap();
        let mut st5 = S {
            conf: conf5.clone(),
            devices: vec![d_c1.clone(), d_c2.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };
        request_delete_target(&mut st5, 0, "").unwrap();
        confirm_delete(&mut st5, "").unwrap();
        let partial5 = conf5.join(format!("{TITLES_MIGRATED_MARKER}.parcial"));
        assert!(!partial5.exists(), "nome compartilhado com dispositivo restante não deve ser registrado");

        let _ = std::fs::remove_dir_all(&conf);
        let _ = std::fs::remove_dir_all(&conf2);
        let _ = std::fs::remove_dir_all(&conf3);
        let _ = std::fs::remove_dir_all(&conf4);
        let _ = std::fs::remove_dir_all(&conf5);
        let _ = std::fs::remove_dir_all(&cache_parent);
    }

    #[test]
    fn origem_cifrada_migra_sem_registro_e_sem_aviso() {
        let src_enc_dir = rtsp::private_dir().unwrap();
        let src_plain_dir = rtsp::private_dir().unwrap();
        let conf_enc = rtsp::private_dir().unwrap();
        let conf_plain = rtsp::private_dir().unwrap();

        let d_casa = dev("Casa", "10.0.0.1", 4);
        save(&src_enc_dir, std::slice::from_ref(&d_casa), "senha1234").unwrap();
        let enc_src = src_enc_dir.join("devices.conf");

        // Origem já cifrada migra sem criar .legado-origem e sem gerar aviso
        assert_eq!(migrate_from(&conf_enc, &enc_src, None).unwrap(), None);
        assert!(conf_enc.join("devices.conf").is_file());
        assert!(!conf_enc.join(LEGACY_ORIGIN_FILE).exists());
        let kind_enc = classify_conf(read_conf(&conf_enc).unwrap()).unwrap();
        assert!(matches!(kind_enc, ConfKind::Encrypted(_)));
        let resolved_enc = resolve_legacy_plain_path(&conf_enc, &kind_enc, &enc_src).unwrap();
        assert_eq!(resolved_enc, None);
        let mut st_enc = S {
            conf: conf_enc.clone(),
            legacy_plain_path: resolved_enc,
            ..Default::default()
        };
        complete_login(&mut st_enc, &kind_enc, "senha1234", "").unwrap();
        assert_eq!(take_legacy_notice(&mut st_enc), None);

        // BKP: envelope cifrado também migra sem criar .legado-origem
        let conf_bkp = rtsp::private_dir().unwrap();
        let bkp_src = src_enc_dir.join("backup.bak");
        export_backup(&src_enc_dir, std::slice::from_ref(&d_casa), "senha1234", &bkp_src).unwrap();
        assert_eq!(migrate_from(&conf_bkp, &bkp_src, None).unwrap(), None);
        assert!(conf_bkp.join("devices.conf").is_file());
        assert!(!conf_bkp.join(LEGACY_ORIGIN_FILE).exists());
        let _ = std::fs::remove_dir_all(&conf_bkp);

        // Registros separados por "|" sem cabeçalho gravam o registro mesmo sendo classificados como Encrypted
        let conf_nohdr = rtsp::private_dir().unwrap();
        let nohdr_src = src_plain_dir.join("sem_cabecalho.conf");
        std::fs::write(&nohdr_src, "Casa|dvr|10.0.0.1|u|p|4|554|dahua\n").unwrap();
        let nohdr_canon = std::fs::canonicalize(&nohdr_src).unwrap_or_else(|_| nohdr_src.clone());
        assert!(matches!(
            classify_conf(Some(std::fs::read_to_string(&nohdr_src).unwrap())),
            Ok(ConfKind::Encrypted(_))
        ));
        assert_eq!(migrate_from(&conf_nohdr, &nohdr_src, None).unwrap(), Some(nohdr_canon));
        assert!(conf_nohdr.join(LEGACY_ORIGIN_FILE).is_file());
        let _ = std::fs::remove_dir_all(&conf_nohdr);

        // Texto puro malformado também registra a origem
        let conf_bad = rtsp::private_dir().unwrap();
        let bad_src = src_plain_dir.join("malformado.conf");
        std::fs::write(&bad_src, "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCasa|dvr\n").unwrap();
        assert!(classify_conf(Some(std::fs::read_to_string(&bad_src).unwrap())).is_err());
        assert!(migrate_from(&conf_bad, &bad_src, None).unwrap().is_some());
        assert!(conf_bad.join(LEGACY_ORIGIN_FILE).is_file());
        let _ = std::fs::remove_dir_all(&conf_bad);

        // Origem em texto puro continua gravando registro e avisando
        let plain_src = src_plain_dir.join("devices.conf");
        std::fs::write(
            &plain_src,
            "# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCasa|dvr|10.0.0.1|u|p|4|554|dahua\n",
        )
        .unwrap();
        let plain_canon = std::fs::canonicalize(&plain_src).unwrap_or_else(|_| plain_src.clone());
        assert_eq!(migrate_from(&conf_plain, &plain_src, None).unwrap(), Some(plain_canon.clone()));
        assert!(conf_plain.join(LEGACY_ORIGIN_FILE).is_file());
        let kind_plain = classify_conf(read_conf(&conf_plain).unwrap()).unwrap();
        assert!(matches!(kind_plain, ConfKind::Legacy(_)));
        let resolved_plain = resolve_legacy_plain_path(&conf_plain, &kind_plain, &plain_src).unwrap();
        assert_eq!(resolved_plain, Some(plain_canon.clone()));

        let _ = std::fs::remove_dir_all(&src_enc_dir);
        let _ = std::fs::remove_dir_all(&src_plain_dir);
        let _ = std::fs::remove_dir_all(&conf_enc);
        let _ = std::fs::remove_dir_all(&conf_plain);
    }

    #[cfg(unix)]
    #[test]
    fn link_simbolico_devices_conf_legado_avisa_alvo_e_preserva_texto_puro() {
        let conf = rtsp::private_dir().unwrap();
        let conf_err = rtsp::private_dir().unwrap();
        let ext_dir = rtsp::private_dir().unwrap();
        let leg_bytes = b"# name|type|ip|user|pass|max_channels|rtsp_port|brand\nCasa|dvr|10.0.0.1|u|p|4|554|dahua\n";

        let target = ext_dir.join("legado_real.conf");
        std::fs::write(&target, leg_bytes).unwrap();
        let target_canon = std::fs::canonicalize(&target).unwrap();

        let other = ext_dir.join("outro.conf");
        std::fs::write(&other, leg_bytes).unwrap();
        let prev_origin = ext_dir.join("anterior.conf");
        std::fs::write(&prev_origin, leg_bytes).unwrap();

        std::os::unix::fs::symlink(&target, conf.join("devices.conf")).unwrap();
        write_legacy_origin(&conf, &prev_origin).unwrap();

        // Abertura detecta link simbólico legado, grava .legado-origem com alvo canônico (prioridade)
        let kind_leg = classify_conf(read_conf(&conf).unwrap()).unwrap();
        assert!(matches!(kind_leg, ConfKind::Legacy(_)));
        let resolved = resolve_legacy_plain_path(&conf, &kind_leg, &other).unwrap();
        assert_eq!(resolved, Some(target_canon.clone()));
        assert_eq!(read_legacy_origin(&conf).unwrap(), Some(target_canon.clone()));

        // Falha ao gravar .legado-origem para link simbólico devolve Err
        std::os::unix::fs::symlink(&target, conf_err.join("devices.conf")).unwrap();
        std::fs::create_dir_all(conf_err.join(LEGACY_ORIGIN_FILE)).unwrap();
        let kind_err = classify_conf(read_conf(&conf_err).unwrap()).unwrap();
        assert!(resolve_legacy_plain_path(&conf_err, &kind_err, &other).is_err());

        // Definir senha troca o link pelo arquivo cifrado e mantém o alvo intacto
        let mut st = S {
            conf: conf.clone(),
            legacy_plain_path: resolved,
            ..Default::default()
        };
        complete_login(&mut st, &kind_leg, "senha1234", "senha1234").unwrap();
        assert!(!std::fs::symlink_metadata(conf.join("devices.conf")).unwrap().file_type().is_symlink());
        assert_eq!(std::fs::read(&target).unwrap(), leg_bytes, "alvo do link deve permanecer intacto");

        // Reabrir com o cadastro já cifrado continua devolvendo o aviso com o caminho do alvo
        let kind_enc = classify_conf(read_conf(&conf).unwrap()).unwrap();
        assert!(matches!(kind_enc, ConfKind::Encrypted(_)));
        let reopened = resolve_legacy_plain_path(&conf, &kind_enc, &other).unwrap();
        assert_eq!(reopened, Some(target_canon.clone()));
        st.legacy_plain_path = reopened;
        assert_eq!(take_legacy_notice(&mut st), Some(target_canon));
        assert!(conf.join(LEGACY_ORIGIN_FILE).exists());
        remove_legacy_origin(&conf);
        assert!(!conf.join(LEGACY_ORIGIN_FILE).exists());

        let _ = std::fs::remove_dir_all(&conf);
        let _ = std::fs::remove_dir_all(&conf_err);
        let _ = std::fs::remove_dir_all(&ext_dir);
    }

    #[test]
    fn editar_titulo_com_migracao_pendente_recusa_sem_criar_arquivo_e_preserva_apos_migrar() {
        let d_casa = dev("Casa", "10.0.0.1", 4);
        let d_loja = dev("Loja", "10.0.0.2", 4);
        let d_matriz = dev("Matriz", "10.0.0.1", 4);
        let no_legacy = PathBuf::from("/tmp/skald-inexistente-legado-ed.conf");

        let conf = rtsp::private_dir().unwrap();
        let cache_parent = rtsp::private_dir().unwrap();
        let old_cache = cache_parent.join("cameras_edit");
        std::fs::write(&old_cache, b"bloqueado").unwrap();
        save(&conf, &[d_casa.clone(), d_loja.clone()], "senha1234").unwrap();
        migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();

        let mut st = S {
            conf: conf.clone(),
            legacy_titles_cache: Some(old_cache.clone()),
            devices: vec![d_casa.clone(), d_loja.clone()],
            pw: "senha1234".into(),
            editing: Some(0),
            ..Default::default()
        };

        // 1) Cache ilegível recusa editar título, cita o cache antigo e não cria Casa.titles
        let err_edit = save_channel_title(&st, 0, 1, "Novo").unwrap_err();
        assert!(
            err_edit.contains(&old_cache.display().to_string()),
            "mensagem deve citar o caminho do cache antigo: {err_edit}"
        );
        assert!(!rtsp::titles_path(&conf, &d_casa).exists(), "não pode criar .titles parcial");

        // 2) Renomear continua recusado
        assert!(apply_save_form(&mut st, d_matriz.clone()).is_err());

        // 3) Dispositivo com .titles local ou ausente no cache antigo continua editável
        let conf_local = rtsp::private_dir().unwrap();
        save(&conf_local, std::slice::from_ref(&d_casa), "senha1234").unwrap();
        std::fs::write(rtsp::titles_path(&conf_local, &d_casa), "1|Local\n").unwrap();
        let st_local = S {
            conf: conf_local.clone(),
            legacy_titles_cache: Some(old_cache.clone()),
            devices: vec![d_casa.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };
        save_channel_title(&st_local, 0, 2, "Fundos").unwrap();
        assert_eq!(rtsp::load_titles(&conf_local, &d_casa).get(&1).map(String::as_str), Some("Local"));
        assert_eq!(rtsp::load_titles(&conf_local, &d_casa).get(&2).map(String::as_str), Some("Fundos"));

        let cache_dir_other = cache_parent.join("cameras_vazio");
        std::fs::create_dir_all(&cache_dir_other).unwrap();
        let conf_other = rtsp::private_dir().unwrap();
        save(&conf_other, std::slice::from_ref(&d_loja), "senha1234").unwrap();
        let st_other = S {
            conf: conf_other.clone(),
            legacy_titles_cache: Some(cache_dir_other),
            devices: vec![d_loja.clone()],
            pw: "senha1234".into(),
            ..Default::default()
        };
        save_channel_title(&st_other, 0, 1, "Caixa").unwrap();
        assert_eq!(rtsp::load_titles(&conf_other, &d_loja).get(&1).map(String::as_str), Some("Caixa"));

        // 4) Após corrigir o cache e migrar, editar um canal mantém os demais e renomear leva todos
        std::fs::remove_file(&old_cache).unwrap();
        std::fs::create_dir_all(&old_cache).unwrap();
        std::fs::write(rtsp::titles_path(&old_cache, &d_casa), "1|Portaria\n2|Garagem\n").unwrap();
        migrate_from(&conf, &no_legacy, Some(&old_cache)).unwrap();
        assert!(conf.join(TITLES_MIGRATED_MARKER).exists());

        save_channel_title(&st, 0, 1, "Entrada").unwrap();
        let t_casa = rtsp::load_titles(&conf, &d_casa);
        assert_eq!(t_casa.get(&1).map(String::as_str), Some("Entrada"));
        assert_eq!(t_casa.get(&2).map(String::as_str), Some("Garagem"));

        st.editing = Some(0);
        apply_save_form(&mut st, d_matriz.clone()).unwrap();
        assert!(!rtsp::titles_path(&conf, &d_casa).exists());
        let t_mat = rtsp::load_titles(&conf, &d_matriz);
        assert_eq!(t_mat.get(&1).map(String::as_str), Some("Entrada"));
        assert_eq!(t_mat.get(&2).map(String::as_str), Some("Garagem"));

        let _ = std::fs::remove_dir_all(&conf);
        let _ = std::fs::remove_dir_all(&conf_local);
        let _ = std::fs::remove_dir_all(&conf_other);
        let _ = std::fs::remove_dir_all(&cache_parent);
    }

    fn init_slint_test_platform() {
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
    }

    #[test]
    fn nomes_precedencia_usuario_aparelho_e_padrao() {
        let d = dev("DVR Loja", "10.0.0.10", 4);
        let mut user = BTreeMap::new();
        user.insert(1, "Portaria Manual".to_string());
        user.insert(2, "".to_string()); // renomeado para vazio volta ao nome do aparelho

        let mut from_dev = BTreeMap::new();
        from_dev.insert(1, "Entrada DVR".to_string());
        from_dev.insert(2, "Garagem".to_string());
        from_dev.insert(3, "Fundos".to_string());
        let ok_entry: Result<BTreeMap<u32, String>, String> = Ok(from_dev);

        assert_eq!(channel_name(&user, Some(&ok_entry), 1), "Portaria Manual");
        assert_eq!(channel_name(&user, Some(&ok_entry), 2), "Garagem");
        assert_eq!(channel_name(&user, Some(&ok_entry), 3), "Fundos");
        assert_eq!(channel_name(&user, Some(&ok_entry), 4), "Canal 4");

        let rows = view_rows_from(&d, &user, Some(&ok_entry));
        let labels: Vec<&str> = rows.iter().map(|r| r.label.as_str()).collect();
        assert_eq!(labels, vec!["Portaria Manual", "Garagem", "Fundos", "Canal 4"]);

        assert_eq!(mosaic_row_label(&d.name, 1, &user, Some(&ok_entry)), "DVR Loja — Canal 1 (Portaria Manual)");
        assert_eq!(mosaic_row_label(&d.name, 2, &user, Some(&ok_entry)), "DVR Loja — Canal 2 (Garagem)");
        assert_eq!(mosaic_row_label(&d.name, 4, &user, Some(&ok_entry)), "DVR Loja — Canal 4");

        assert_eq!(
            player_channel_names(&d, &user, Some(&ok_entry)),
            vec!["Portaria Manual", "Garagem", "Fundos", "Canal 4"]
        );

        let err_entry: Result<BTreeMap<u32, String>, String> = Err(names::AUTH_ERR.into());
        assert_eq!(channel_name(&user, Some(&err_entry), 1), "Portaria Manual");
        assert_eq!(channel_name(&user, Some(&err_entry), 2), "Canal 2");
        assert_eq!(channel_name(&user, None, 3), "Canal 3");
    }

    #[test]
    fn busca_nomes_auth_nao_repete_e_outra_credencial_repete() {
        let mut d_bad = dev("DVR1", "10.0.0.20", 8);
        d_bad.pass = "errada".into();
        let mut cam = dev("Cam1", "10.0.0.21", 1);
        cam.typ = "cam".into();

        let mut s = S {
            devices: vec![d_bad.clone(), cam.clone()],
            ..Default::default()
        };

        // Câmera sozinha nunca busca; DVR busca uma vez e marca em andamento
        let batch1 = take_dev_names_batch(&mut s, vec![d_bad.clone(), cam.clone(), d_bad.clone()], true);
        assert_eq!(batch1.len(), 1);
        assert_eq!(batch1[0].name, "DVR1");
        assert!(!should_fetch_dev_names(&s, &d_bad, true));
        assert!(!should_fetch_dev_names(&s, &cam, true));

        // Erro de credencial impede novas tentativas com a mesma chave
        let key_bad = dev_name_key(&d_bad);
        assert!(!record_dev_names_result(&mut s, &key_bad, Err(names::AUTH_ERR.into())));
        assert!(!should_fetch_dev_names(&s, &d_bad, true));
        assert!(!should_fetch_dev_names(&s, &d_bad, false));
        assert!(take_dev_names_batch(&mut s, vec![d_bad.clone()], true).is_empty());

        // Outra credencial (senha alterada) permite buscar novamente
        let mut d_ok = d_bad.clone();
        d_ok.pass = "certa".into();
        s.devices[0] = d_ok.clone();
        assert!(should_fetch_dev_names(&s, &d_ok, false));
        let batch2 = take_dev_names_batch(&mut s, vec![d_ok.clone()], false);
        assert_eq!(batch2.len(), 1);

        // Erro transiente: mosaico (retry=false) não repete, nova abertura (retry=true) repete
        let key_ok = dev_name_key(&d_ok);
        assert!(!record_dev_names_result(&mut s, &key_ok, Err("timeout".into())));
        assert!(!should_fetch_dev_names(&s, &d_ok, false));
        assert!(should_fetch_dev_names(&s, &d_ok, true));

        // Resultado de dispositivo removido/alterado no meio é descartado pela chave
        let mut d_gone = dev("Antigo", "10.0.0.99", 4);
        d_gone.pass = "x".into();
        let key_gone = dev_name_key(&d_gone);
        s.dev_names_busy.insert(key_gone.clone());
        let mut map = BTreeMap::new();
        map.insert(1, "Portao".to_string());
        assert!(!record_dev_names_result(&mut s, &key_gone, Ok(map)));
        assert!(!s.dev_names.contains_key(&key_gone));
        assert!(!s.dev_names_busy.contains(&key_gone));
    }

    #[test]
    fn trocar_canal_invalida_ptz_e_envia_stop_ao_alvo_antigo() {
        init_slint_test_platform();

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
                    r#"<trt:Profiles token="profOld"><tt:PTZConfiguration token="cOld"/></trt:Profiles>"#.to_string()
                } else if req.contains("GetStreamUri") {
                    "<trt:MediaUri><tt:Uri>rtsp://127.0.0.1/cam/realmonitor?channel=1&amp;subtype=0</tt:Uri></trt:MediaUri>".to_string()
                } else if req.contains("GetNodes") {
                    "<tptz:Node/>".to_string()
                } else if req.contains("Shutdown") {
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    break;
                } else {
                    "<ok/>".to_string()
                };
                let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = s.write_all(resp.as_bytes());
            }
        });

        let mut old_ptz = onvif::Ptz::new_with_port("127.0.0.1", port, "u", "p");
        old_ptz.connect(1, false, &|| false).unwrap();
        let move_flag = Arc::new(AtomicBool::new(false));
        let sh = Arc::new(Mutex::new(S {
            ptz: Some(Arc::new(old_ptz)),
            ptz_gen: 7,
            ptz_move_stop: Some(move_flag.clone()),
            ..Default::default()
        }));

        let ui = MainWindow::new().unwrap();
        ui.set_ptz_on(true);
        ui.set_z_ready(true);
        let w = ui.as_weak();

        // Troca de canal para e invalida PTZ antes do nav; erro de nav fecha painel
        nav_player(&ui, &sh, &w, 1, None);
        ptz_flush();

        let _ = ureq::post(&format!("http://127.0.0.1:{port}/m")).send("Shutdown");
        h.join().unwrap();

        {
            let s = sh.lock().unwrap();
            assert_eq!(s.ptz_gen, 8);
            assert!(s.ptz.is_none());
        }
        assert!(move_flag.load(SeqCst));
        assert!(!ui.get_z_ready());
        assert!(!ui.get_ptz_on());
        let log = reqs.lock().unwrap();
        assert!(log.iter().any(|r| r.contains("<Stop ") && r.contains("profOld")));
    }

    #[test]
    fn camera_sozinha_tem_v_single_e_escapes_do_painel_ptz() {
        init_slint_test_platform();

        let mut cam = dev("Cam Portao", "127.0.0.1", 1);
        cam.typ = "cam".into();
        let dvr = dev("DVR Sede", "127.0.0.1", 4);
        let conf = rtsp::private_dir().unwrap();
        let mut dev_names = HashMap::new();
        dev_names.insert(dev_name_key(&dvr), Ok(BTreeMap::new()));
        let sh = Arc::new(Mutex::new(S {
            conf: conf.clone(),
            devices: vec![cam, dvr],
            dev_names,
            ..Default::default()
        }));

        let ui = MainWindow::new().unwrap();
        ui.window().set_size(slint::PhysicalSize::new(1000, 640));
        let w = ui.as_weak();

        // Abrir DVR: v-single = false, abre modal "view", não chama live direto
        let mut live_called = 0usize;
        ui.set_sel(1);
        open_device_with_live(&ui, &sh, &w, |_, _, _| { live_called += 1; });
        assert!(!ui.get_v_single());
        assert_eq!(ui.get_modal(), "view");
        assert_eq!(live_called, 0);

        // Abrir câmera sozinha: v-single = true, não abre modal "view", v-sel = 0, chama live direto
        ui.set_modal("".into());
        ui.set_sel(0);
        ui.set_v_sel(3);
        open_device_with_live(&ui, &sh, &w, |_, _, _| { live_called += 1; });
        assert!(ui.get_v_single());
        assert_eq!(ui.get_v_sel(), 0);
        assert_ne!(ui.get_modal(), "view");
        assert_eq!(live_called, 1);

        // No player: Esc com ptz-on fecha só o painel; sem ptz-on fecha o player; tecla "p" alterna
        let ptz_closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ptz_opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let player_closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        {
            let c = ptz_closes.clone();
            let ui_w = ui.as_weak();
            ui.on_ptz_close(move || {
                c.fetch_add(1, SeqCst);
                if let Some(u) = ui_w.upgrade() {
                    u.set_ptz_on(false);
                }
            });
        }
        {
            let c = ptz_opens.clone();
            let ui_w = ui.as_weak();
            ui.on_open_ptz(move || {
                c.fetch_add(1, SeqCst);
                if let Some(u) = ui_w.upgrade() {
                    u.set_ptz_on(true);
                }
            });
        }
        {
            let c = player_closes.clone();
            ui.on_player_close(move || {
                c.fetch_add(1, SeqCst);
            });
        }

        let send_key = |k: slint::SharedString| {
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyPressed { text: k.clone() });
            ui.window().dispatch_event(slint::platform::WindowEvent::KeyReleased { text: k });
        };

        ui.set_page("player".into());
        ui.set_modal("".into());
        slint::platform::update_timers_and_animations();

        send_key("p".into());
        assert_eq!(ptz_opens.load(SeqCst), 1);
        assert!(ui.get_ptz_on());

        send_key(slint::platform::Key::Escape.into());
        assert_eq!(ptz_closes.load(SeqCst), 1);
        assert_eq!(player_closes.load(SeqCst), 0);
        assert!(!ui.get_ptz_on());

        send_key(slint::platform::Key::Escape.into());
        assert_eq!(player_closes.load(SeqCst), 1);

        let _ = std::fs::remove_dir_all(&conf);
    }
}
