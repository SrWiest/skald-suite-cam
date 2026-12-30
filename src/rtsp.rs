use crate::model::Device;
use crate::proc::{cmd, Cleanup, Registry};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc, Arc, OnceLock,
    },
    time::{Duration, Instant},
};

pub const MAX_MINUTOS: u32 = 1440;

pub fn duration_secs(minutes: u32) -> Option<u64> {
    if minutes == 0 || minutes > MAX_MINUTOS {
        return None;
    }
    u64::from(minutes).checked_mul(60)
}

pub fn retry_delay(failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(5);
    Duration::from_secs((1u64 << shift).min(30))
}

pub(crate) fn private_dir_in(base: &Path) -> std::io::Result<PathBuf> {
    #[cfg(unix)]
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    for _ in 0..32 {
        let dir = base.join(format!("skald-{:016x}", rand::random::<u64>()));
        let mut b = std::fs::DirBuilder::new();
        #[cfg(unix)]
        b.mode(0o700);
        match b.create(&dir) {
            Ok(()) => {
                #[cfg(unix)]
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
                return Ok(dir);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "falha ao criar diretório privado",
    ))
}

pub(crate) fn private_dir() -> std::io::Result<PathBuf> {
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|p| p.is_dir())
        .unwrap_or_else(std::env::temp_dir);
    private_dir_in(&base)
}

const WATCHDOG_LUA: &str = r#"
local failures = 0
local last_pts = nil
local last_pts_time = mp.get_time()
local retry_timer = nil
local retrying = false
local active_pos = mp.get_property_number("playlist-pos") or 0
local saved_paths = {}
local last_path = nil

local function save_path(pos, p)
    if p and p ~= "" then
        last_path = p
        if pos ~= nil and pos >= 0 then
            saved_paths[pos] = p
        end
    end
end

local function resolve_target_path(pos)
    local p = mp.get_property("playlist/" .. tostring(pos) .. "/filename")
    if p and p ~= "" then return p end
    if saved_paths[pos] and saved_paths[pos] ~= "" then return saved_paths[pos] end
    p = mp.get_property("path")
    if p and p ~= "" then return p end
    return last_path
end

do
    local p = mp.get_property("path") or mp.get_property("playlist/" .. tostring(active_pos) .. "/filename")
    save_path(active_pos, p)
end

local function retry_delay(n)
    local d = 1
    for _ = 2, math.min(n, 6) do d = d * 2 end
    if d > 30 then d = 30 end
    return d
end

local function cancel_retry()
    if retry_timer then
        retry_timer:kill()
        retry_timer = nil
    end
    retrying = false
end

local function show_no_signal()
    mp.osd_message("Sem imagem", 3600)
end

local function reload_pos(target_pos, target_path)
    retry_timer = nil
    retrying = false
    last_pts = nil
    last_pts_time = mp.get_time()
    local cur = mp.get_property_number("playlist-pos")
    if cur ~= nil and cur >= 0 and cur ~= target_pos then return end
    local cnt = mp.get_property_number("playlist-count", 0) or 0
    if cnt > 1 and target_pos >= 0 and target_pos < cnt then
        mp.commandv("playlist-play-index", tostring(target_pos))
    else
        local path = target_path or resolve_target_path(target_pos)
        if path and path ~= "" then
            mp.commandv("loadfile", path, "replace")
        end
    end
end

local function schedule_retry()
    if retrying then return end
    retrying = true
    failures = failures + 1
    show_no_signal()
    local target = active_pos
    local target_path = resolve_target_path(target)
    save_path(target, target_path)
    local delay = retry_delay(failures)
    retry_timer = mp.add_timeout(delay, function() reload_pos(target, target_path) end)
end

mp.observe_property("path", "string", function(_, p)
    save_path(active_pos, p)
end)

mp.observe_property("video-pts", "number", function(_, val)
    if val ~= nil and val ~= last_pts then
        last_pts = val
        last_pts_time = mp.get_time()
        if failures > 0 or retrying then
            failures = 0
            cancel_retry()
            mp.osd_message("", 0.1)
        end
    end
end)

mp.observe_property("playlist-pos", "number", function(_, pos)
    if pos ~= nil and pos >= 0 then
        if pos ~= active_pos then
            active_pos = pos
            failures = 0
            last_pts = nil
            last_pts_time = mp.get_time()
            cancel_retry()
            mp.osd_message("", 0.1)
        end
        save_path(pos, mp.get_property("path"))
    end
end)

mp.register_event("start-file", function()
    last_pts = nil
    last_pts_time = mp.get_time()
    local pos = mp.get_property_number("playlist-pos")
    if pos ~= nil and pos >= 0 then
        active_pos = pos
    end
    save_path(active_pos, mp.get_property("path"))
end)

mp.register_event("end-file", function(ev)
    if ev and (ev.reason == "eof" or ev.reason == "error") then
        schedule_retry()
    end
end)

mp.add_periodic_timer(0.5, function()
    if not retrying and (mp.get_time() - last_pts_time) >= 5.0 then
        schedule_retry()
    end
end)
"#;

fn enc(s: &str) -> String {
    s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-._~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}
fn auth(d: &Device) -> String { format!("{}:{}@{}:{}", enc(&d.user), enc(&d.pass), d.ip, d.port) }

pub fn live_url(d: &Device, ch: u32, main: bool) -> String {
    if d.brand == "hikvision" { format!("rtsp://{}/Streaming/Channels/{}0{}", auth(d), ch, if main { 1 } else { 2 }) }
    else { format!("rtsp://{}/cam/realmonitor?channel={}&subtype={}", auth(d), ch, if main { 0 } else { 1 }) }
}

// start/end: "yyyy_MM_dd_HH_mm_ss"
pub fn playback_url(d: &Device, ch: u32, start: &str, end: &str) -> String {
    let hik = |t: &str| { let t = t.replace('_', ""); format!("{}T{}Z", &t[..8], &t[8..]) };
    if d.brand == "hikvision" { format!("rtsp://{}/Streaming/tracks/{}01?starttime={}&endtime={}", auth(d), ch, hik(start), hik(end)) }
    else { format!("rtsp://{}/cam/playback?channel={}&subtype=0&starttime={}&endtime={}", auth(d), ch, start, end) }
}

#[cfg(test)]
fn wait(mut c: std::process::Child, secs: u64) -> Option<std::process::ExitStatus> {
    let t = Instant::now();
    loop {
        if let Ok(Some(s)) = c.try_wait() { return Some(s); }
        if t.elapsed() > Duration::from_secs(secs) { let _ = c.kill(); let _ = c.wait(); return None; }
        std::thread::sleep(Duration::from_millis(40));
    }
}

fn wait_entry(
    reg: &Registry,
    entry: &Arc<crate::proc::Entry>,
    secs: u64,
    should_stop: impl Fn() -> bool,
) -> Option<std::process::ExitStatus> {
    let t = Instant::now();
    loop {
        if should_stop() || reg.is_shutting_down() {
            if let Some(mut c) = entry.child.lock().unwrap_or_else(|e| e.into_inner()).take() {
                let _ = c.kill();
                let _ = c.wait();
            }
            entry.run_cleanup();
            reg.unregister(entry);
            return None;
        }
        enum Step {
            Running,
            Exited(Option<std::process::ExitStatus>),
            Taken,
        }
        let step = {
            let mut guard = entry.child.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_mut() {
                Some(c) => match c.try_wait() {
                    Ok(Some(st)) => {
                        *guard = None;
                        Step::Exited(Some(st))
                    }
                    Ok(None) => Step::Running,
                    Err(_) => {
                        *guard = None;
                        Step::Exited(None)
                    }
                },
                None => Step::Taken,
            }
        };
        match step {
            Step::Exited(st) => {
                if !st.is_some_and(|s| s.success()) {
                    entry.run_cleanup();
                }
                reg.unregister(entry);
                return st;
            }
            Step::Taken => {
                entry.run_cleanup();
                reg.unregister(entry);
                return None;
            }
            Step::Running => {
                if t.elapsed() > Duration::from_secs(secs) {
                    if let Some(mut c) = entry.child.lock().unwrap_or_else(|e| e.into_inner()).take() {
                        let _ = c.kill();
                        let _ = c.wait();
                    }
                    entry.run_cleanup();
                    reg.unregister(entry);
                    return None;
                }
                std::thread::sleep(Duration::from_millis(40));
            }
        }
    }
}

pub(crate) fn probe_in(
    reg: Arc<Registry>,
    bin: &str,
    url: &str,
    secs: u64,
    should_stop: impl Fn() -> bool,
) -> bool {
    if should_stop() || reg.is_shutting_down() {
        return false;
    }
    let Ok(Some((entry, out))) = reg.spawn_and_register(|| {
        let mut c = cmd(bin)
            .args([
                "-rtsp_transport", "tcp", "-v", "error",
                "-timeout", &(secs * 1_000_000).to_string(),
                "-analyzeduration", "750000", "-probesize", "65536",
                "-select_streams", "v:0", "-show_entries", "stream=codec_name",
                "-of", "default=nw=1", url,
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let out = c.stdout.take();
        Ok::<_, std::io::Error>((c, None, out))
    }) else {
        return false;
    };
    let (tx, rx) = mpsc::sync_channel(1);
    let _ = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(o) = out {
            let _ = o.take(4096).read_to_string(&mut s);
        }
        let _ = tx.send(s);
    });
    if wait_entry(&reg, &entry, secs + 3, &should_stop).is_none() {
        return false;
    }
    rx.recv_timeout(Duration::from_millis(500))
        .unwrap_or_default()
        .contains("codec_name=")
}

pub fn probe_until(url: &str, secs: u64, should_stop: impl Fn() -> bool) -> bool {
    probe_in(crate::proc::global(), "ffprobe", url, secs, should_stop)
}

pub(crate) fn build_mpv_args(live: bool, extra: &[String], script: Option<&Path>) -> Vec<String> {
    let mut a: Vec<String> = ["--no-config", "--hwdec=auto-safe", "--vo=gpu", "--rtsp-transport=tcp", "--no-correct-pts", "--really-quiet", "--vd-lavc-threads=4"].map(String::from).into();
    let more: &[&str] = if live {
        &["--profile=low-latency", "--cache=yes", "--cache-secs=0.5", "--demuxer-readahead-secs=0.5", "--demuxer-lavf-analyzeduration=0", "--demuxer-lavf-probesize=32768", "--keep-open=always", "--idle=yes"]
    } else {
        &["--cache=yes", "--cache-secs=3", "--demuxer-readahead-secs=2"]
    };
    a.extend(more.iter().map(|s| s.to_string()));
    if let Some(s) = script {
        a.push(format!("--script={}", s.display()));
    }
    a.extend_from_slice(extra);
    a
}

fn write_private_file(path: &Path, content: &[u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut f = opts.open(path)?;
    f.write_all(content)
}

fn spawn_mpv_cmd(bin: &str, args: &[String]) -> std::io::Result<std::process::Child> {
    let mut c = cmd(bin);
    c.args(args);
    #[cfg(unix)]
    if std::env::var_os("DISPLAY").is_some() {
        // Remove WAYLAND_DISPLAY só quando DISPLAY existe (L1).
        c.env_remove("WAYLAND_DISPLAY");
    }
    c.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
}

pub(crate) fn spawn_mpv_prepared_in<F>(
    reg: Arc<Registry>,
    bin: &str,
    prepare: F,
    on_exit: Option<Box<dyn Fn(i32) + Send + 'static>>,
    on_done: Option<Box<dyn FnOnce() + Send + 'static>>,
    max_wait: Option<Duration>,
) -> Result<std::thread::JoinHandle<()>, String>
where
    F: FnOnce() -> Result<(Option<PathBuf>, Vec<String>), String>,
{
    let bin = bin.to_string();
    let Some((entry, ())) = reg.spawn_and_register(move || {
        let (cleanup_dir, args) = prepare()?;
        match spawn_mpv_cmd(&bin, &args) {
            Ok(child) => Ok((child, cleanup_dir.map(Cleanup::Dir), ())),
            Err(e) => {
                if let Some(d) = cleanup_dir {
                    let _ = std::fs::remove_dir_all(&d);
                }
                Err(format!("mpv: {e}"))
            }
        }
    })? else {
        return Err("encerrando".into());
    };
    Ok(std::thread::spawn(move || {
        enum Step {
            Running,
            Exited(Option<std::process::ExitStatus>),
            Taken,
        }
        let started = Instant::now();
        loop {
            let step = {
                let mut guard = entry.child.lock().unwrap_or_else(|e| e.into_inner());
                match guard.as_mut() {
                    Some(child) => match child.try_wait() {
                        Ok(Some(st)) => {
                            *guard = None;
                            Step::Exited(Some(st))
                        }
                        Ok(None) => Step::Running,
                        Err(_) => {
                            *guard = None;
                            Step::Exited(None)
                        }
                    },
                    None => Step::Taken,
                }
            };
            match step {
                Step::Running => {
                    if let Some(limit) = max_wait
                        && started.elapsed() > limit
                    {
                        if let Some(mut child) =
                            entry.child.lock().unwrap_or_else(|e| e.into_inner()).take()
                        {
                            let _ = child.kill();
                            let _ = child.wait();
                        }
                        entry.run_cleanup();
                        reg.unregister(&entry);
                        if let Some(done) = on_done {
                            done();
                        }
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(40));
                }
                Step::Exited(status) => {
                    // M1/M2: remove playlist/diretório ANTES de retirar do registro.
                    entry.run_cleanup();
                    reg.unregister(&entry);
                    if let Some(done) = on_done {
                        done();
                    }
                    let code = status.and_then(|s| s.code()).unwrap_or(-1);
                    if status.is_some_and(|s| !s.success())
                        && !reg.is_shutting_down()
                        && let Some(cb) = on_exit
                    {
                        cb(code);
                    }
                    return;
                }
                Step::Taken => {
                    entry.run_cleanup();
                    reg.unregister(&entry);
                    if let Some(done) = on_done {
                        done();
                    }
                    return;
                }
            }
        }
    }))
}

#[cfg(all(test, unix))]
pub(crate) fn spawn_mpv_in(
    reg: Arc<Registry>,
    bin: &str,
    args: &[String],
    cleanup_dir: Option<PathBuf>,
    on_exit: Option<Box<dyn Fn(i32) + Send + 'static>>,
    max_wait: Option<Duration>,
) -> Result<std::thread::JoinHandle<()>, String> {
    let cleanup_for_err = cleanup_dir.clone();
    let res = spawn_mpv_prepared_in(
        reg,
        bin,
        move || Ok((cleanup_dir, args.to_vec())),
        on_exit,
        None,
        max_wait,
    );
    if res.is_err()
        && let Some(d) = cleanup_for_err
    {
        let _ = std::fs::remove_dir_all(&d);
    }
    res
}

#[cfg(all(test, unix))]
pub(crate) fn spawn_mpv_with(
    bin: &str,
    args: &[String],
    cleanup_dir: Option<PathBuf>,
    on_exit: Option<Box<dyn Fn(i32) + Send + 'static>>,
) -> Result<std::thread::JoinHandle<()>, String> {
    spawn_mpv_in(
        crate::proc::global(),
        bin,
        args,
        cleanup_dir,
        on_exit,
        Some(Duration::from_secs(2)),
    )
}

fn prepare_mpv(
    url: &str,
    live: bool,
    extra: &[String],
) -> Result<(Option<PathBuf>, Vec<String>), String> {
    let d = private_dir().map_err(|e| format!("mpv: {e}"))?;
    let playlist = d.join("skald-playlist.m3u8");
    if let Err(e) = write_private_file(&playlist, url.as_bytes()) {
        let _ = std::fs::remove_dir_all(&d);
        return Err(format!("mpv: {e}"));
    }
    let script = if live {
        let s = d.join("watchdog.lua");
        if let Err(e) = std::fs::write(&s, WATCHDOG_LUA) {
            let _ = std::fs::remove_dir_all(&d);
            return Err(format!("mpv: {e}"));
        }
        Some(s)
    } else {
        None
    };
    let mut a = build_mpv_args(live, extra, script.as_deref());
    a.push(format!("--playlist={}", playlist.display()));
    Ok((Some(d), a))
}

pub fn play_mpv(
    url: &str,
    live: bool,
    extra: &[String],
    on_exit: Option<Box<dyn Fn(i32) + Send + 'static>>,
    on_done: Option<Box<dyn FnOnce() + Send + 'static>>,
) -> Result<(), String> {
    #[cfg(test)]
    let max_wait = Some(Duration::from_secs(2));
    #[cfg(not(test))]
    let max_wait = None;
    spawn_mpv_prepared_in(
        crate::proc::global(),
        "mpv",
        || prepare_mpv(url, live, extra),
        on_exit,
        on_done,
        max_wait,
    )
    .map(|_| ())
}

pub(crate) fn snapshot_in(
    reg: Arc<Registry>,
    bin: &str,
    url: &str,
    dest: &Path,
    should_stop: impl Fn() -> bool,
) -> bool {
    if should_stop() || reg.is_shutting_down() {
        return false;
    }
    let _ = std::fs::remove_file(dest);
    let Ok(Some((entry, ()))) = reg.spawn_and_register(|| {
        let c = cmd(bin)
            .args([
                "-nostdin", "-y", "-rtsp_transport", "tcp",
                "-analyzeduration", "500000", "-probesize", "524288",
                "-i", url, "-vframes", "1", "-q:v", "5", "-f", "image2",
            ])
            .arg(dest)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        Ok::<_, std::io::Error>((c, Some(Cleanup::File(dest.to_path_buf())), ()))
    }) else {
        return false;
    };
    let ok = wait_entry(&reg, &entry, 8, &should_stop).is_some_and(|s| s.success());
    if !ok {
        let _ = std::fs::remove_file(dest);
        return false;
    }
    dest.metadata().map(|m| m.len() > 0).unwrap_or(false)
}

#[cfg(all(test, unix))]
pub(crate) fn snapshot_with(bin: &str, url: &str, dest: &Path) -> bool {
    snapshot_in(crate::proc::global(), bin, url, dest, || false)
}

pub fn snapshot_until(url: &str, dest: &Path, should_stop: impl Fn() -> bool) -> bool {
    snapshot_in(crate::proc::global(), "ffmpeg", url, dest, should_stop)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DownloadOutcome {
    Complete {
        path: PathBuf,
        kept_existing: bool,
    },
    Partial {
        path: PathBuf,
        got_secs: Option<u64>,
        req_secs: u64,
    },
}

fn format_dur(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h}h{m:02}m{s:02}s")
    } else if m > 0 {
        format!("{m}m{s:02}s")
    } else {
        format!("{s}s")
    }
}

impl DownloadOutcome {
    pub(crate) fn message(&self) -> String {
        match self {
            Self::Complete { path, kept_existing: true } => {
                format!("O arquivo existente foi mantido. Salvo em {}", path.display())
            }
            Self::Complete { path, kept_existing: false } => {
                format!("Salvo em {}", path.display())
            }
            Self::Partial { path, got_secs, req_secs } => {
                let obtido = match got_secs {
                    Some(s) => format_dur(*s),
                    None => "0s (duração não informada)".into(),
                };
                format!(
                    "Gravação incompleta: obtido {} de {}. Salvo em {}",
                    obtido,
                    format_dur(*req_secs),
                    path.display()
                )
            }
        }
    }
}

type ProgressCb = Arc<std::sync::Mutex<Box<dyn Fn(u8) + Send + 'static>>>;

fn is_download_complete(got_us: Option<u64>, req_secs: u64) -> bool {
    let Some(got) = got_us else { return false };
    if got == 0 {
        return false;
    }
    let req_us = u128::from(req_secs).saturating_mul(1_000_000);
    let tol_us = 5_000_000u128.max(req_us.saturating_mul(2) / 100);
    u128::from(got) >= req_us.saturating_sub(tol_us)
}

fn suffixed_candidate(dest: &Path, suffix: &str) -> PathBuf {
    let parent = dest.parent().unwrap_or(Path::new("."));
    let stem = dest.file_stem().unwrap_or_else(|| std::ffi::OsStr::new("video"));
    let mut name = std::ffi::OsString::from(stem);
    name.push(suffix);
    if let Some(ext) = dest.extension() {
        name.push(".");
        name.push(ext);
    }
    parent.join(name)
}

fn partial_candidate(dest: &Path, n: u32) -> PathBuf {
    if n <= 1 {
        suffixed_candidate(dest, " (parcial)")
    } else {
        suffixed_candidate(dest, &format!(" (parcial {n})"))
    }
}

fn numbered_candidate(dest: &Path, n: u32) -> PathBuf {
    suffixed_candidate(dest, &format!(" ({n})"))
}

fn parse_video_duration_us(out: &str) -> Option<u64> {
    let raw = out.lines().find(|l| !l.trim().is_empty())?.trim();
    let val = raw.strip_prefix("duration=").unwrap_or(raw).trim();
    let secs: f64 = val.parse().ok()?;
    if !secs.is_finite() || secs <= 0.0 {
        return None;
    }
    let us = secs * 1_000_000.0;
    if !us.is_finite() || us > (u64::MAX as f64) {
        return None;
    }
    let us_u64 = us.round() as u64;
    (us_u64 > 0).then_some(us_u64)
}

fn probe_video_duration_us(
    reg: &Registry,
    probe_bin: &str,
    file: &Path,
    stop: &AtomicBool,
) -> Option<u64> {
    if stop.load(SeqCst) || reg.is_shutting_down() {
        return None;
    }
    let Ok(Some((entry, out))) = reg.spawn_and_register(|| {
        let mut c = cmd(probe_bin)
            .args([
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-show_entries",
                "stream=duration",
                "-of",
                "default=nw=1:nk=1",
                "-i",
            ])
            .arg(file)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let out = c.stdout.take();
        Ok::<_, std::io::Error>((c, None, out))
    }) else {
        return None;
    };
    let (tx, rx) = mpsc::sync_channel(1);
    let _ = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut o) = out {
            let _ = o.by_ref().take(4096).read_to_end(&mut buf);
            let _ = std::io::copy(&mut o, &mut std::io::sink());
        }
        let _ = tx.send(String::from_utf8_lossy(&buf).into_owned());
    });
    let status = wait_entry(reg, &entry, 5, || stop.load(SeqCst))?;
    if !status.success() {
        return None;
    }
    let text = rx.recv_timeout(Duration::from_millis(500)).ok()?;
    parse_video_duration_us(&text)
}

fn default_rename_noreplace(src: &Path, dst: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        crate::rename_noreplace(src, dst)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (src, dst);
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
}

fn publish_no_replace_with(
    tmp: &Path,
    dst: &Path,
    link_fn: &impl Fn(&Path, &Path) -> std::io::Result<()>,
    noreplace_fn: &impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<PathBuf> {
    match link_fn(tmp, dst) {
        Ok(()) => {
            let _ = std::fs::remove_file(tmp);
            Ok(dst.to_path_buf())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(e),
        Err(e) if crate::is_hard_link_unsupported(&e) => {
            match noreplace_fn(tmp, dst) {
                Ok(()) => return Ok(dst.to_path_buf()),
                Err(re) if re.kind() == std::io::ErrorKind::AlreadyExists => return Err(re),
                Err(re)
                    if matches!(re.raw_os_error(), Some(22 | 38 | 95))
                        || re.kind() == std::io::ErrorKind::Unsupported => {}
                Err(re) => return Err(re),
            }
            // Sem hard link nem RENAME_NOREPLACE, nome aleatório evita disputar ou sobrescrever destino existente.
            let uniq = suffixed_candidate(dst, &format!(" {:016x}", rand::random::<u64>()));
            std::fs::rename(tmp, &uniq)?;
            Ok(uniq)
        }
        Err(e) => Err(e),
    }
}

fn publish_partial_with(
    tmp: &Path,
    dest: &Path,
    link_fn: impl Fn(&Path, &Path) -> std::io::Result<()>,
    noreplace_fn: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<PathBuf, String> {
    for n in 1..=10_000u32 {
        let cand = partial_candidate(dest, n);
        match publish_no_replace_with(tmp, &cand, &link_fn, &noreplace_fn) {
            Ok(path) => return Ok(path),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => {
                let _ = std::fs::remove_file(tmp);
                return Err(format!("Falha ao salvar o arquivo parcial: {e}"));
            }
        }
    }
    let _ = std::fs::remove_file(tmp);
    Err("Falha ao salvar o arquivo parcial: limite de nomes atingido".into())
}

fn publish_partial(tmp: &Path, dest: &Path) -> Result<PathBuf, String> {
    publish_partial_with(tmp, dest, |a, b| std::fs::hard_link(a, b), default_rename_noreplace)
}

fn publish_complete_no_replace_with(
    tmp: &Path,
    dest: &Path,
    link_fn: impl Fn(&Path, &Path) -> std::io::Result<()>,
    noreplace_fn: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<(PathBuf, bool), String> {
    let mut collided = false;
    for n in 0..=10_000u32 {
        let cand = if n == 0 { dest.to_path_buf() } else { numbered_candidate(dest, n) };
        match publish_no_replace_with(tmp, &cand, &link_fn, &noreplace_fn) {
            Ok(path) => return Ok((path, collided)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                collided = true;
                continue;
            }
            Err(e) => {
                let _ = std::fs::remove_file(tmp);
                return Err(format!("Falha ao salvar o arquivo: {e}"));
            }
        }
    }
    let _ = std::fs::remove_file(tmp);
    Err("Falha ao salvar o arquivo: limite de nomes atingido".into())
}

fn publish_complete_no_replace(tmp: &Path, dest: &Path) -> Result<(PathBuf, bool), String> {
    publish_complete_no_replace_with(tmp, dest, |a, b| std::fs::hard_link(a, b), default_rename_noreplace)
}

fn finalize_download(
    reg: &Registry,
    probe_bin: &str,
    tmp: &Path,
    dest: &Path,
    stop: &AtomicBool,
    req_secs: u64,
) -> Result<DownloadOutcome, String> {
    if stop.load(SeqCst) || reg.is_shutting_down() {
        let _ = std::fs::remove_file(tmp);
        return Err("Download cancelado".into());
    }
    let ok = std::fs::metadata(tmp).map(|m| m.len() > 0).unwrap_or(false);
    if !ok {
        let _ = std::fs::remove_file(tmp);
        return Err(if stop.load(SeqCst) || reg.is_shutting_down() {
            "Download cancelado".into()
        } else {
            "Falha no download: arquivo vazio".into()
        });
    }
    let video_us = probe_video_duration_us(reg, probe_bin, tmp, stop);
    // A1/M3: disputa única via AtomicBool antes da publicação definitiva
    if stop.swap(true, SeqCst) || reg.is_shutting_down() {
        let _ = std::fs::remove_file(tmp);
        return Err("Download cancelado".into());
    }
    if is_download_complete(video_us, req_secs) {
        let (path, kept_existing) = publish_complete_no_replace(tmp, dest).map_err(|e| {
            if reg.is_shutting_down() {
                "Download cancelado".into()
            } else {
                e
            }
        })?;
        Ok(DownloadOutcome::Complete { path, kept_existing })
    } else {
        let path = publish_partial(tmp, dest).map_err(|e| {
            if reg.is_shutting_down() {
                "Download cancelado".into()
            } else {
                e
            }
        })?;
        Ok(DownloadOutcome::Partial {
            path,
            got_secs: video_us.map(|u| u / 1_000_000),
            req_secs,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn download_secs_in(
    reg: Arc<Registry>,
    bin: &str,
    probe_bin: &str,
    url: &str,
    dest: &Path,
    secs: u64,
    stop: &AtomicBool,
    on_progress: Option<Box<dyn Fn(u8) + Send + 'static>>,
) -> Result<DownloadOutcome, String> {
    if secs == 0 {
        return Err("Duração inválida".into());
    }
    let Some(timeout) = secs.checked_mul(3).and_then(|v| v.checked_add(60)) else {
        return Err("Duração inválida".into());
    };
    if stop.load(SeqCst) || reg.is_shutting_down() {
        return Err("Download cancelado".into());
    }
    let cb: Option<ProgressCb> = on_progress.map(|f| Arc::new(std::sync::Mutex::new(f)));
    let parent = dest.parent().unwrap_or(Path::new("."));
    let tmp = parent.join(format!(".skald-dl-{:016x}.tmp", rand::random::<u64>()));
    let outcome = {
        let _guard = run_download(reg.clone(), bin, url, &tmp, secs, timeout, stop, cb.clone())?;
        finalize_download(&reg, probe_bin, &tmp, dest, stop, secs)?
    };
    if matches!(outcome, DownloadOutcome::Complete { .. })
        && let Some(cb) = &cb
    {
        (cb.lock().unwrap_or_else(|e| e.into_inner()))(100);
    }
    Ok(outcome)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn download_in(
    reg: Arc<Registry>,
    bin: &str,
    probe_bin: &str,
    url: &str,
    dest: &Path,
    minutes: u32,
    stop: &AtomicBool,
    on_progress: Option<Box<dyn Fn(u8) + Send + 'static>>,
) -> Result<DownloadOutcome, String> {
    let Some(secs) = duration_secs(minutes) else { return Err("Duração inválida".into()); };
    download_secs_in(reg, bin, probe_bin, url, dest, secs, stop, on_progress)
}

pub(crate) fn download_with(
    bin: &str,
    url: &str,
    dest: &Path,
    minutes: u32,
    stop: &AtomicBool,
    on_progress: Option<Box<dyn Fn(u8) + Send + 'static>>,
) -> Result<DownloadOutcome, String> {
    download_in(crate::proc::global(), bin, "ffprobe", url, dest, minutes, stop, on_progress)
}

fn read_line_bounded<R: BufRead>(r: &mut R, out: &mut Vec<u8>, limit: usize) -> usize {
    out.clear();
    let mut total = 0usize;
    loop {
        let buf = match r.fill_buf() {
            Ok([]) | Err(_) => return total,
            Ok(b) => b,
        };
        let pos = buf.iter().position(|&b| b == b'\n');
        let take = pos.map_or(buf.len(), |i| i + 1);
        if out.len() < limit {
            let avail = (limit - out.len()).min(take);
            out.extend_from_slice(&buf[..avail]);
        }
        r.consume(take);
        total += take;
        if pos.is_some() {
            return total;
        }
    }
}

fn read_tail_bounded(mut r: impl Read, max_bytes: usize) -> String {
    let mut tail = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match r.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if n >= max_bytes {
                    tail.clear();
                    tail.extend_from_slice(&chunk[n - max_bytes..n]);
                } else {
                    if tail.len() + n > max_bytes {
                        let drop_n = tail.len() + n - max_bytes;
                        tail.drain(..drop_n);
                    }
                    tail.extend_from_slice(&chunk[..n]);
                }
            }
        }
    }
    String::from_utf8_lossy(&tail).into_owned()
}

fn parse_out_time_us(line: &str) -> Option<u64> {
    let trimmed = line.trim();
    let val = trimmed
        .strip_prefix("out_time_us=")
        .or_else(|| trimmed.strip_prefix("out_time_ms="))?;
    let us: i64 = val.trim().parse().ok()?;
    u64::try_from(us).ok()
}

fn parse_progress_pct(line: &str, total_secs: u64) -> Option<u8> {
    let total_us = u128::from(total_secs).checked_mul(1_000_000)?;
    if total_us == 0 {
        return None;
    }
    let us = parse_out_time_us(line)?;
    let pct = (u128::from(us).saturating_mul(100) / total_us).min(99) as u8;
    Some(pct)
}

struct DownloadGuard {
    reg: Arc<Registry>,
    entry: Arc<crate::proc::Entry>,
}

impl Drop for DownloadGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.entry.child.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = c.kill();
            let _ = c.wait();
        }
        self.entry.run_cleanup();
        self.reg.unregister(&self.entry);
    }
}

#[allow(clippy::too_many_arguments)]
fn run_download(
    reg: Arc<Registry>,
    bin: &str,
    url: &str,
    tmp: &Path,
    secs: u64,
    timeout: u64,
    stop: &AtomicBool,
    on_progress: Option<ProgressCb>,
) -> Result<DownloadGuard, String> {
    if stop.load(SeqCst) || reg.is_shutting_down() {
        return Err("Download cancelado".into());
    }
    let Some((entry, (out, err))) = reg.spawn_and_register(|| {
        if stop.load(SeqCst) {
            return Err("Download cancelado".to_string());
        }
        let mut child = cmd(bin)
            .args([
                "-nostdin",
                "-progress",
                "pipe:1",
                "-rtsp_transport",
                "tcp",
                "-i",
                url,
                "-t",
                &secs.to_string(),
                "-map",
                "0:v:0",
                "-map",
                "0:a:0?",
                "-c:v",
                "copy",
                "-c:a",
                "aac",
                "-f",
                "mp4",
                "-movflags",
                "+faststart",
            ])
            .arg(tmp)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("Falha ao iniciar ffmpeg: {e}"))?;
        let out = child.stdout.take();
        let err = child.stderr.take();
        Ok((child, Some(Cleanup::File(tmp.to_path_buf())), (out, err)))
    })? else {
        return Err("Download cancelado".into());
    };
    let guard = DownloadGuard { reg: reg.clone(), entry };
    let (out_tx, out_rx) = mpsc::sync_channel::<()>(1);
    if let Some(out) = out {
        let _ = std::thread::spawn(move || {
            let mut reader = BufReader::new(out);
            let mut line_buf = Vec::with_capacity(256);
            let mut last_pct: Option<u8> = None;
            while read_line_bounded(&mut reader, &mut line_buf, 4096) > 0 {
                let line = String::from_utf8_lossy(&line_buf);
                if let Some(pct) = parse_progress_pct(&line, secs)
                    && last_pct != Some(pct)
                {
                    last_pct = Some(pct);
                    if let Some(cb) = &on_progress {
                        (cb.lock().unwrap_or_else(|e| e.into_inner()))(pct);
                    }
                }
            }
            let _ = out_tx.send(());
        });
    } else {
        let _ = out_tx.send(());
    }
    let (err_tx, err_rx) = mpsc::sync_channel(1);
    if let Some(err) = err {
        let _ = std::thread::spawn(move || {
            let tail = read_tail_bounded(err, 8192);
            let _ = err_tx.send(tail);
        });
    } else {
        let _ = err_tx.send(String::new());
    }
    let t = Instant::now();
    loop {
        if stop.load(SeqCst) || reg.is_shutting_down() {
            return Err("Download cancelado".into());
        }
        enum Step {
            Running,
            Exited(std::process::ExitStatus),
            Taken,
            Err(std::io::Error),
        }
        let step = {
            let mut child_guard = guard.entry.child.lock().unwrap_or_else(|e| e.into_inner());
            match child_guard.as_mut() {
                Some(c) => match c.try_wait() {
                    Ok(Some(s)) => {
                        *child_guard = None;
                        Step::Exited(s)
                    }
                    Ok(None) => Step::Running,
                    Err(e) => {
                        *child_guard = None;
                        Step::Err(e)
                    }
                },
                None => Step::Taken,
            }
        };
        match step {
            Step::Exited(s) => {
                if s.success() {
                    let _ = out_rx.recv_timeout(Duration::from_secs(2));
                    if stop.load(SeqCst) || reg.is_shutting_down() {
                        return Err("Download cancelado".into());
                    }
                    return Ok(guard);
                }
                drop(guard);
                let err_str = err_rx.recv_timeout(Duration::from_millis(500)).unwrap_or_default();
                return Err(format!("Falha no download: {}", motivo_curto(url, &err_str)));
            }
            Step::Taken => {
                return Err("Download cancelado".into());
            }
            Step::Err(e) => {
                return Err(format!("Falha no ffmpeg: {e}"));
            }
            Step::Running => {}
        }
        if t.elapsed() > Duration::from_secs(timeout) {
            return Err("Tempo esgotado no download".into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Motivo curto do stderr, sem URL nem credenciais (A1).
fn motivo_curto(url: &str, err: &str) -> String {
    static RE_RTSP: OnceLock<regex::Regex> = OnceLock::new();
    static RE_CRED: OnceLock<regex::Regex> = OnceLock::new();
    let re_rtsp = RE_RTSP.get_or_init(|| regex::Regex::new(r#"(?i)rtsp[s]?://[^\s'"]+"#).unwrap());
    let re_cred = RE_CRED.get_or_init(|| regex::Regex::new(r#"[^\s/'":]+:[^\s'"]+@[^\s'"]*"#).unwrap());
    let mut s = if url.is_empty() {
        err.to_string()
    } else {
        err.replace(url, "<url>")
    };
    s = re_rtsp.replace_all(&s, "<url>").into_owned();
    s = re_cred.replace_all(&s, "<url>").into_owned();
    let line = s
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("falha")
        .trim();
    line.chars().take(200).collect()
}

pub(crate) fn clean_name(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() || "_.-".contains(c) { c } else { '_' })
        .collect()
}

pub(crate) fn titles_path(conf: &Path, d: &Device) -> PathBuf {
    conf.join(format!("{}.titles", clean_name(&d.name)))
}

pub fn load_titles(conf: &Path, d: &Device) -> BTreeMap<u32, String> {
    std::fs::read_to_string(titles_path(conf, d)).unwrap_or_default().lines()
        .filter_map(|l| { let (a, b) = l.split_once('|')?; Some((a.trim().parse().ok()?, b.trim().to_string())) }).collect()
}

pub fn save_title(conf: &Path, d: &Device, ch: u32, name: &str) -> Result<(), String> {
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;
    use std::io::Write;
    let dst = titles_path(conf, d);
    let mut t: BTreeMap<u32, String> = match std::fs::read_to_string(&dst) {
        Ok(raw) => raw.lines()
            .filter_map(|l| { let (a, b) = l.split_once('|')?; Some((a.trim().parse().ok()?, b.trim().to_string())) })
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(e) => return Err(format!("erro ao ler títulos: {e}")),
    };
    t.insert(ch, name.into());
    let s: String = t.iter().map(|(k, v)| format!("{k}|{v}\n")).collect();
    let tmp = (0..32).find_map(|_| {
        let p = conf.join(format!(".titles-{:016x}.tmp", rand::random::<u64>()));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        match opts.open(&p) {
            Ok(mut f) => match f.write_all(s.as_bytes()).and_then(|_| f.sync_all()) {
                Ok(()) => Some(Ok(p)),
                Err(e) => {
                    let _ = std::fs::remove_file(&p);
                    Some(Err(e.to_string()))
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
            Err(e) => Some(Err(e.to_string())),
        }
    }).ok_or_else(|| "falha ao criar arquivo temporário de títulos".to_string())??;
    if let Err(e) = std::fs::rename(&tmp, &dst) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.to_string());
    }
    Ok(())
}

pub(crate) fn prepare_live_list(urls: &[String], start: usize, base: Option<&Path>) -> Result<(PathBuf, Vec<String>), String> {
    let dir = match base {
        Some(b) => private_dir_in(b),
        None => private_dir(),
    }
    .map_err(|e| e.to_string())?;
    let conf = dir.join("skald-mpv-input.conf");
    let script = dir.join("watchdog.lua");
    let mut c = String::from("LEFT playlist-prev\nRIGHT playlist-next\nPGUP playlist-prev\nPGDWN playlist-next\nf cycle fullscreen\n");
    for n in 1..=9 { c += &format!("{n} playlist-play-index {}\n", n - 1); }
    if let Err(e) = std::fs::write(&conf, c).and_then(|_| std::fs::write(&script, WATCHDOG_LUA)) {
        let _ = std::fs::remove_dir_all(&dir);
        return Err(e.to_string());
    }
    let mut a: Vec<String> = ["--no-config", "--hwdec=auto-safe", "--vo=gpu", "--rtsp-transport=tcp", "--really-quiet", "--vd-lavc-threads=4",
        "--profile=low-latency", "--cache=yes", "--cache-secs=0.5", "--demuxer-readahead-secs=0.5", "--demuxer-lavf-analyzeduration=0", "--demuxer-lavf-probesize=32768",
        "--keep-open=always", "--idle=yes",
        "--force-window=yes", "--osd-level=1", "--osd-align-x=left", "--osd-font-size=28",
        "--osd-msg1=CAM ${playlist-pos-1}/${playlist-count}  (← → troca, 1-9 pula)", "--title=SKALD SUITE CAM — canal ${playlist-pos-1}/${playlist-count}"].map(String::from).into();
    let playlist = dir.join("skald-playlist.m3u8");
    if let Err(e) = write_private_file(&playlist, urls.join("\n").as_bytes()) {
        let _ = std::fs::remove_dir_all(&dir);
        return Err(e.to_string());
    }
    a.push(format!("--input-conf={}", conf.display()));
    a.push(format!("--script={}", script.display()));
    a.push(format!("--playlist-start={start}"));
    a.push(format!("--playlist={}", playlist.display()));
    Ok((dir, a))
}

/// Live de todos os canais numa só janela mpv: ←/→ (ou PgUp/PgDn, < >) trocam de canal; 1-9 pulam direto.
pub fn play_live_list(
    urls: &[String],
    start: usize,
    on_exit: Option<Box<dyn Fn(i32) + Send + 'static>>,
    on_done: Option<Box<dyn FnOnce() + Send + 'static>>,
) -> Result<(), String> {
    #[cfg(test)]
    let max_wait = Some(Duration::from_secs(2));
    #[cfg(not(test))]
    let max_wait = None;
    spawn_mpv_prepared_in(
        crate::proc::global(),
        "mpv",
        || prepare_live_list(urls, start, None).map(|(dir, a)| (Some(dir), a)),
        on_exit,
        on_done,
        max_wait,
    )
    .map(|_| ())
}

#[cfg(test)]
mod t {
    use super::*;
    fn dev(b: &str) -> Device { Device { name: "x".into(), typ: "dvr".into(), ip: "1.2.3.4".into(), user: "a".into(), pass: "p@s".into(), max: 4, port: 554, brand: b.into() } }
    #[test]
    fn urls() {
        assert_eq!(live_url(&dev("dahua"), 2, false), "rtsp://a:p%40s@1.2.3.4:554/cam/realmonitor?channel=2&subtype=1");
        assert_eq!(live_url(&dev("hikvision"), 2, true), "rtsp://a:p%40s@1.2.3.4:554/Streaming/Channels/201");
        assert!(playback_url(&dev("hikvision"), 1, "2026_12_01_10_00_00", "2026_12_01_10_05_00").contains("starttime=20261201T100000Z"));
    }

    #[test]
    fn duration_secs_limites() {
        assert_eq!(duration_secs(0), None);
        assert_eq!(duration_secs(1), Some(60));
        assert_eq!(duration_secs(1440), Some(86_400));
        assert_eq!(duration_secs(1441), None);
        assert_eq!(duration_secs(u32::MAX), None);
        let stop = AtomicBool::new(false);
        assert!(download_with("false", "rtsp://x", Path::new("/nonexistent/out.mp4"), 0, &stop, None).is_err());
        assert!(download_with("false", "rtsp://x", Path::new("/nonexistent/out.mp4"), 1441, &stop, None).is_err());
        assert!(download_with("false", "rtsp://x", Path::new("/nonexistent/out.mp4"), u32::MAX, &stop, None).is_err());
    }

    #[test]
    fn retry_delay_progressivo_e_teto() {
        assert_eq!(retry_delay(1), Duration::from_secs(1));
        assert_eq!(retry_delay(2), Duration::from_secs(2));
        assert_eq!(retry_delay(3), Duration::from_secs(4));
        assert_eq!(retry_delay(4), Duration::from_secs(8));
        assert_eq!(retry_delay(5), Duration::from_secs(16));
        assert_eq!(retry_delay(6), Duration::from_secs(30));
        assert_eq!(retry_delay(20), Duration::from_secs(30));
        assert_eq!(retry_delay(u32::MAX), Duration::from_secs(30));
    }

    #[cfg(unix)]
    #[test]
    fn private_dir_e_permissoes_e_limpeza_mpv() {
        use std::os::unix::fs::PermissionsExt;
        let base = std::env::temp_dir().join(format!("skald-test-base-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let pre = base.join("preexistente.txt");
        std::fs::write(&pre, b"manter").unwrap();

        let d1 = private_dir_in(&base).unwrap();
        let d2 = private_dir_in(&base).unwrap();
        assert_ne!(d1, d2);
        assert_eq!(std::fs::metadata(&d1).unwrap().permissions().mode() & 0o777, 0o700);
        assert_eq!(std::fs::metadata(&d2).unwrap().permissions().mode() & 0o777, 0o700);

        let (p_dir, args) = prepare_live_list(&["rtsp://a/1".into()], 0, Some(&base)).unwrap();
        assert!(p_dir.exists());
        assert!(args.iter().any(|x| x == "--keep-open=always"));
        assert!(args.iter().any(|x| x.starts_with("--script=")));
        assert!(args.iter().any(|x| x.starts_with("--input-conf=")));
        // falha de spawn limpa imediatamente
        assert!(spawn_mpv_with("/bin/nonexistent-mpv-binary", &args, Some(p_dir.clone()), None).is_err());
        assert!(!p_dir.exists());

        // saída após término limpa sem afetar arquivo preexistente
        let (p_dir2, args2) = prepare_live_list(&["rtsp://a/1".into()], 0, Some(&base)).unwrap();
        let h = spawn_mpv_with("true", &args2, Some(p_dir2.clone()), None).unwrap();
        h.join().unwrap();
        assert!(!p_dir2.exists());
        assert_eq!(std::fs::read(&pre).unwrap(), b"manter");

        let lento = private_dir_in(&base).unwrap();
        let inicio = Instant::now();
        spawn_mpv_with("sleep", &["8".into()], Some(lento.clone()), None).unwrap().join().unwrap();
        assert!(inicio.elapsed() < Duration::from_secs(6));
        assert!(!lento.exists());

        // playback gravado não carrega watchdog ao vivo
        let rec = build_mpv_args(false, &[], None);
        assert!(!rec.iter().any(|x| x.starts_with("--script=") || x == "--keep-open=always"));

        let _ = std::fs::remove_dir_all(&d1);
        let _ = std::fs::remove_dir_all(&d2);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn ffmpeg_nostdin_eof_e_snapshot_falho() {
        use std::os::unix::fs::PermissionsExt;
        let dir = private_dir().unwrap();
        let log = dir.join("args.log");
        let script = dir.join("mock_ffmpeg.sh");
        // Verifica stdin em EOF (0 bytes) e cria arquivo se última arg não conter "fail"
        let sh = format!(
            "#!/bin/sh\nbytes=$(cat | wc -c)\necho \"STDIN=$bytes ARGS=$*\" >> \"{}\"\n[ \"$bytes\" -eq 0 ] || exit 9\nfor last in \"$@\"; do :; done\ncase \"$1$last\" in\n  *fail-exit*) echo partial > \"$last\"; exit 1 ;;\n  *empty-out*) : > \"$last\"; exit 0 ;;\n  *) echo ok > \"$last\"; exit 0 ;;\nesac\n",
            log.display()
        );
        std::fs::write(&script, sh).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();

        let snap_ok = dir.join("ok.jpg");
        assert!(snapshot_with(script.to_str().unwrap(), "rtsp://cam/1", &snap_ok));
        assert!(snap_ok.exists());

        let snap_fail = dir.join("fail-exit.jpg");
        assert!(!snapshot_with(script.to_str().unwrap(), "rtsp://cam/1", &snap_fail));
        assert!(!snap_fail.exists(), "arquivo parcial não deve permanecer em erro");

        let snap_empty = dir.join("empty-out.jpg");
        assert!(!snapshot_with(script.to_str().unwrap(), "rtsp://cam/1", &snap_empty));

        let dl_ok = dir.join("clip.mp4");
        let stop = AtomicBool::new(false);
        assert!(download_with(script.to_str().unwrap(), "rtsp://cam/1", &dl_ok, 2, &stop, None).is_ok());

        let logged = std::fs::read_to_string(&log).unwrap();
        for line in logged.lines() {
            assert!(line.contains("STDIN=0"), "stdin não estava em EOF: {line}");
            assert!(line.contains("-nostdin"), "faltou -nostdin: {line}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn download_falha_nao_toca_destino_e_nao_soba_temp() {
        // Teste obrigatório A1: binário falso que falha; destino preexistente
        // permanece intacto e não sobra temporário.
        use std::os::unix::fs::PermissionsExt;
        let dir = private_dir().unwrap();
        let fake = dir.join("fake_ffmpeg.sh");
        std::fs::write(&fake, "#!/bin/sh\nexit 1\n").unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700)).unwrap();

        let dest = dir.join("preexistente.mp4");
        std::fs::write(&dest, b"conteudo valioso").unwrap();

        let stop = AtomicBool::new(false);
        let res = download_with(fake.to_str().unwrap(), "rtsp://cam/1", &dest, 2, &stop, None);
        assert!(res.is_err(), "deve falhar com binário falso: {res:?}");
        assert_eq!(std::fs::read(&dest).unwrap(), b"conteudo valioso");

        let nomes: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert!(
            !nomes.iter().any(|n| n.starts_with(".skald-dl-") && n.ends_with(".tmp")),
            "temporário sobrou: {nomes:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn watchdog_lua_reconecta_sem_path_e_sem_playlist_pos() {
        let dir = private_dir().unwrap();
        let wd_file = dir.join("watchdog.lua");
        let driver = dir.join("driver.lua");
        let out_log = dir.join("cmds.log");
        std::fs::write(&wd_file, WATCHDOG_LUA).unwrap();

        let lua_driver = format!(
            r#"
local real_mp = mp
local log_path = {log:?}
local wd_path = {wd:?}

local function write_log(lines)
    local f = assert(io.open(log_path, "w"))
    for _, l in ipairs(lines) do f:write(l .. "\n") end
    f:close()
end

local function run_scenario(init_props, fn)
    local now = 100.0
    local props = {{}}
    for k, v in pairs(init_props) do props[k] = v end
    local observers = {{}}
    local events = {{}}
    local timers = {{}}
    local cmds = {{}}

    _G.mp = {{
        get_time = function() return now end,
        get_property = function(k, def)
            local v = props[k]
            if v == nil then return def end
            return v
        end,
        get_property_number = function(k, def)
            local v = props[k]
            if v == nil then return def end
            return tonumber(v)
        end,
        observe_property = function(name, _, cb)
            observers[name] = observers[name] or {{}}
            table.insert(observers[name], cb)
        end,
        register_event = function(name, cb)
            events[name] = events[name] or {{}}
            table.insert(events[name], cb)
        end,
        add_timeout = function(sec, cb)
            local t = {{ due = now + sec, cb = cb, killed = false }}
            table.insert(timers, t)
            return {{ kill = function() t.killed = true end }}
        end,
        add_periodic_timer = function(_, _) end,
        osd_message = function(_, _) end,
        commandv = function(...)
            local a = {{...}}
            table.insert(cmds, table.concat(a, " "))
        end,
    }}

    local chunk = assert(loadfile(wd_path))
    chunk()

    local ctx = {{
        set_prop = function(k, v)
            props[k] = v
            if observers[k] then
                for _, cb in ipairs(observers[k]) do cb(k, v) end
            end
        end,
        emit = function(ev, arg)
            if events[ev] then
                for _, cb in ipairs(events[ev]) do cb(arg) end
            end
        end,
        advance = function(dt)
            now = now + dt
            for _, t in ipairs(timers) do
                if not t.killed and t.due <= now then
                    t.killed = true
                    t.cb()
                end
            end
        end,
        cmds = cmds,
    }}
    fn(ctx)
    return cmds
end

local results = {{}}
-- Cenário 1: fluxo único fica ocioso sem path após end-file
local c1 = run_scenario({{ path = "rtsp://cam/unico", ["playlist-pos"] = 0, ["playlist-count"] = 1 }}, function(c)
    c.emit("start-file")
    c.set_prop("path", nil)
    c.set_prop("playlist-pos", nil)
    c.set_prop("playlist-count", 0)
    c.emit("end-file", {{ reason = "error" }})
    c.advance(1.1)
    -- segunda falha sem path ainda recarrega com 2s
    c.emit("end-file", {{ reason = "eof" }})
    c.advance(2.1)
end)
table.insert(results, "S1:" .. table.concat(c1, "|"))

-- Cenário 2: playlist com várias entradas no índice 2 e playlist-pos indisponível após end-file
local c2 = run_scenario({{ path = "rtsp://cam/3", ["playlist-pos"] = 2, ["playlist-count"] = 3 }}, function(c)
    c.emit("start-file")
    c.set_prop("path", nil)
    c.set_prop("playlist-pos", nil)
    c.emit("end-file", {{ reason = "error" }})
    c.advance(1.1)
end)
table.insert(results, "S2:" .. table.concat(c2, "|"))

write_log(results)
_G.mp = real_mp
real_mp.register_event("idle", function() real_mp.commandv("quit") end)
real_mp.add_timeout(0.05, function() real_mp.commandv("quit") end)
real_mp.commandv("quit")
"#,
            log = out_log.to_string_lossy(),
            wd = wd_file.to_string_lossy()
        );
        std::fs::write(&driver, lua_driver).unwrap();
        let child = std::process::Command::new("mpv")
            .args([
                "--no-config",
                "--no-terminal",
                "--vo=null",
                "--ao=null",
                "--idle=yes",
                "--msg-level=all=warn",
                &format!("--script={}", driver.display()),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let st = wait(child, 10).expect("mpv excedeu o prazo no teste de watchdog");
        assert!(st.success(), "mpv falhou ao executar watchdog: {st}");
        let log = std::fs::read_to_string(&out_log).unwrap();
        assert!(
            log.contains("S1:loadfile rtsp://cam/unico replace|loadfile rtsp://cam/unico replace"),
            "fluxo único sem path não recarregou: {log}"
        );
        assert!(
            log.contains("S2:playlist-play-index 2"),
            "playlist índice 2 sem playlist-pos não recarregou: {log}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn b7_save_title_atomico_e_reporta_erro_sem_sobras() {
        let dir = private_dir().unwrap();
        let d = dev("dahua");
        save_title(&dir, &d, 1, "Portaria").unwrap();
        save_title(&dir, &d, 2, "Garagem").unwrap();
        let loaded = load_titles(&dir, &d);
        assert_eq!(loaded.get(&1).map(String::as_str), Some("Portaria"));
        assert_eq!(loaded.get(&2).map(String::as_str), Some("Garagem"));

        // Destino como diretório força erro e não deixa .tmp
        let bad_dir = private_dir().unwrap();
        std::fs::create_dir_all(titles_path(&bad_dir, &d)).unwrap();
        assert!(save_title(&bad_dir, &d, 1, "Falha").is_err());
        let sobras = std::fs::read_dir(&bad_dir).unwrap().flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras, "temporário de títulos não deve sobrar após falha");
        let _ = std::fs::remove_dir_all(&bad_dir);

        // Pasta somente leitura falha sem destruir arquivo existente
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let orig_bytes = std::fs::read(titles_path(&dir, &d)).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
            assert!(save_title(&dir, &d, 3, "NaoGrava").is_err());
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert_eq!(std::fs::read(titles_path(&dir, &d)).unwrap(), orig_bytes);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn shutdown_all_mata_mpv_vivo_e_remove_dir() {
        let reg = Arc::new(Registry::new());
        let dir = private_dir().unwrap();
        let h = spawn_mpv_in(reg.clone(), "sleep", &["30".into()], Some(dir.clone()), None, None).unwrap();
        assert!(dir.exists());
        assert_eq!(reg.len(), 1);

        let t0 = Instant::now();
        reg.shutdown_all();
        h.join().unwrap();
        assert!(t0.elapsed() < Duration::from_secs(3), "shutdown_all demorou: {:?}", t0.elapsed());
        assert!(!dir.exists(), "diretório do mpv não foi removido");
        assert_eq!(reg.len(), 0);

        // Processo criado após shutdown_all não escapa nem deixa diretório
        let dir2 = private_dir().unwrap();
        assert!(spawn_mpv_in(reg.clone(), "sleep", &["30".into()], Some(dir2.clone()), None, None).is_err());
        assert!(!dir2.exists());
        assert_eq!(reg.len(), 0);

        // Processo que termina sozinho sai do registro
        let reg2 = Arc::new(Registry::new());
        let dir3 = private_dir().unwrap();
        let h2 = spawn_mpv_in(reg2.clone(), "true", &[], Some(dir3.clone()), None, None).unwrap();
        h2.join().unwrap();
        assert!(!dir3.exists());
        assert_eq!(reg2.len(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn download_cancelamento_e_shutdown_sem_temporario() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::Mutex;
        let dir = private_dir().unwrap();
        let fake = dir.join("sleep_ffmpeg.sh");
        std::fs::write(
            &fake,
            "#!/bin/sh\nfor last in \"$@\"; do :; done\necho partial > \"$last\"\necho \"out_time_us=30000000\"\necho \"progress=continue\"\nsleep 30\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700)).unwrap();

        let dest = dir.join("existente.mp4");
        std::fs::write(&dest, b"gravacao original").unwrap();

        // (b) Cancelamento via flag stop
        let reg = Arc::new(Registry::new());
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = stop.clone();
        let pcts = Arc::new(Mutex::new(Vec::<u8>::new()));
        let pcts_cb = pcts.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            stop_bg.store(true, SeqCst);
        });
        let t0 = Instant::now();
        let res = download_in(
            reg.clone(),
            fake.to_str().unwrap(),
            "ffprobe",
            "rtsp://u:p@1.2.3.4/1",
            &dest,
            1,
            &stop,
            Some(Box::new(move |p| pcts_cb.lock().unwrap().push(p))),
        );
        assert!(res.is_err(), "cancelamento deve retornar erro: {res:?}");
        assert!(t0.elapsed() < Duration::from_secs(3), "cancelamento demorou: {:?}", t0.elapsed());
        assert_eq!(std::fs::read(&dest).unwrap(), b"gravacao original");
        assert_eq!(reg.len(), 0);
        assert!(pcts.lock().unwrap().contains(&50), "progresso não foi lido: {:?}", *pcts.lock().unwrap());
        let sobras = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras, "temporário sobrou após cancelamento");

        // shutdown_all também mata ffmpeg e apaga temporário
        let reg2 = Arc::new(Registry::new());
        let reg2_bg = reg2.clone();
        let stop2 = AtomicBool::new(false);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            reg2_bg.shutdown_all();
        });
        let t1 = Instant::now();
        let res2 = download_in(reg2.clone(), fake.to_str().unwrap(), "ffprobe", "rtsp://u:p@1.2.3.4/1", &dest, 1, &stop2, None);
        assert!(res2.is_err());
        assert!(t1.elapsed() < Duration::from_secs(3));
        assert_eq!(std::fs::read(&dest).unwrap(), b"gravacao original");
        assert_eq!(reg2.len(), 0);
        let sobras2 = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras2, "temporário sobrou após shutdown_all");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn motivo_curto_sem_credenciais_e_utf8_longo() {
        let url = "rtsp://operador:s%40nh%25a@192.168.1.50:554/Streaming/tracks/101";

        let m1 = motivo_curto(url, &format!("ffmpeg version 6.1\nError opening '{url}': 401 Unauthorized"));
        assert!(!m1.contains("operador") && !m1.contains("s%40nh%25a") && !m1.contains("rtsp://"), "vazou em m1: {m1}");
        assert!(m1.contains("401 Unauthorized"), "perdeu motivo em m1: {m1}");

        // URL alterada pelo ffmpeg (sem porta e com query diferente)
        let m2 = motivo_curto(url, "Error opening input \"rtsp://operador:s%40nh%25a@192.168.1.50/cam?x=1\": Connection refused");
        assert!(!m2.contains("operador") && !m2.contains("s%40nh%25a") && !m2.contains("rtsp://"), "vazou em m2: {m2}");
        assert!(m2.contains("Connection refused"), "perdeu motivo em m2: {m2}");

        // Credencial fora de rtsp:// com @ literal e %
        let m3 = motivo_curto(url, "Auth failed for operador:s@nh%a@192.168.1.50:554");
        assert!(!m3.contains("operador") && !m3.contains("s@nh%a"), "vazou em m3: {m3}");

        // Texto acentuado longo não dá panic no corte em 200 chars
        let longo = "Autenticação inválida: conexão recusada pela câmera — ".repeat(10);
        let m4 = motivo_curto(url, &longo);
        assert_eq!(m4.chars().count(), 200);
    }

    #[cfg(unix)]
    #[test]
    fn playlist_nasce_0600_e_limpa_em_erro() {
        use std::os::unix::fs::PermissionsExt;
        let dir = private_dir().unwrap();
        let (pdir, _) = prepare_live_list(&["rtsp://u:p@1.2.3.4/1".into()], 0, Some(&dir)).unwrap();
        let pl = pdir.join("skald-playlist.m3u8");
        assert_eq!(std::fs::metadata(&pl).unwrap().permissions().mode() & 0o777, 0o600);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn a1_m3_stop_true_ao_fim_do_ffmpeg_preserva_destino() {
        use std::os::unix::fs::PermissionsExt;
        let dir = private_dir().unwrap();
        let fake = dir.join("ok_ffmpeg.sh");
        std::fs::write(&fake, "#!/bin/sh\nfor last in \"$@\"; do :; done\necho novo-video > \"$last\"\necho \"out_time_us=60000000\"\necho \"progress=end\"\nexit 0\n").unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o700)).unwrap();

        let probe_ok = dir.join("ok_ffprobe.sh");
        std::fs::write(&probe_ok, "#!/bin/sh\necho 60.000000\nexit 0\n").unwrap();
        std::fs::set_permissions(&probe_ok, std::fs::Permissions::from_mode(0o700)).unwrap();
        let probe_short = dir.join("short_ffprobe.sh");
        std::fs::write(&probe_short, "#!/bin/sh\necho 10.000000\nexit 0\n").unwrap();
        std::fs::set_permissions(&probe_short, std::fs::Permissions::from_mode(0o700)).unwrap();

        let dest = dir.join("destino.mp4");
        std::fs::write(&dest, b"gravacao preexistente").unwrap();

        // 1) ffmpeg termina com sucesso, mas stop já está true antes do rename -> destino intacto
        let reg = Arc::new(Registry::new());
        let tmp = dir.join(".skald-dl-race.tmp");
        let stop = AtomicBool::new(false);
        let guard1 = run_download(reg.clone(), fake.to_str().unwrap(), "rtsp://u:p@1.2.3.4/1", &tmp, 60, 120, &stop, None).unwrap();
        assert!(tmp.exists());
        assert_eq!(reg.len(), 1);
        stop.store(true, SeqCst);
        let err = finalize_download(&reg, probe_ok.to_str().unwrap(), &tmp, &dest, &stop, 60).unwrap_err();
        drop(guard1);
        assert_eq!(err, "Download cancelado");
        assert!(!tmp.exists(), "temporário deve ser apagado");
        assert_eq!(reg.len(), 0);
        assert_eq!(std::fs::read(&dest).unwrap(), b"gravacao preexistente");

        // 2) gravação ganha disputa (stop era false) -> swap marca true e preserva destino preexistente em (1)
        let tmp2 = dir.join(".skald-dl-win.tmp");
        let stop2 = AtomicBool::new(false);
        let guard2 = run_download(reg.clone(), fake.to_str().unwrap(), "rtsp://u:p@1.2.3.4/1", &tmp2, 60, 120, &stop2, None).unwrap();
        let expected2 = dir.join("destino (1).mp4");
        assert_eq!(
            finalize_download(&reg, probe_ok.to_str().unwrap(), &tmp2, &dest, &stop2, 60).unwrap(),
            DownloadOutcome::Complete { path: expected2.clone(), kept_existing: true }
        );
        drop(guard2);
        assert_eq!(reg.len(), 0);
        assert!(stop2.swap(true, SeqCst), "cancelamento tardio deve observar disputa já ganha pela gravação");
        assert_eq!(std::fs::read(&dest).unwrap(), b"gravacao preexistente");
        assert_eq!(std::fs::read(&expected2).unwrap(), b"novo-video\n");

        // 3) disputa de cancelamento também vale no caminho parcial (não cria arquivo parcial)
        let tmp3 = dir.join(".skald-dl-partial-race.tmp");
        std::fs::write(&tmp3, b"parcial-cancelado").unwrap();
        let stop3 = AtomicBool::new(true);
        let err3 = finalize_download(&reg, probe_short.to_str().unwrap(), &tmp3, &dest, &stop3, 60).unwrap_err();
        assert_eq!(err3, "Download cancelado");
        assert!(!tmp3.exists());
        assert!(!dir.join("destino (parcial).mp4").exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn download_incompleto_parcial_progresso_e_pedido_curto() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::Mutex;
        let dir = private_dir().unwrap();
        let args_log = dir.join("args.log");

        let make_script = |name: &str, body: &str| {
            let p = dir.join(name);
            std::fs::write(&p, body).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o700)).unwrap();
            p
        };

        let p_60 = make_script("fp_60.sh", "#!/bin/sh\necho 60.000000\nexit 0\n");
        let p_20 = make_script("fp_20.sh", "#!/bin/sh\necho 20.000000\nexit 0\n");
        let p_15 = make_script("fp_15.sh", "#!/bin/sh\necho 15.000000\nexit 0\n");
        let p_3 = make_script("fp_3.sh", "#!/bin/sh\necho 3.000000\nexit 0\n");
        let p_na = make_script("fp_na.sh", "#!/bin/sh\necho N/A\nexit 0\n");
        let p_fail = make_script("fp_fail.sh", "#!/bin/sh\nexit 1\n");

        // 1) Completo (60s pedido, 60s de vídeo no ffprobe): progresso limitado a 99 durante execução e 100 só após publicação
        let s_ok = make_script(
            "ff_ok.sh",
            &format!(
                "#!/bin/sh\necho \"$*\" > \"{}\"\nfor last in \"$@\"; do :; done\necho completo > \"$last\"\necho \"out_time_us=30000000\"\necho \"out_time_us=60000000\"\necho \"progress=end\"\nexit 0\n",
                args_log.display()
            ),
        );
        let dest_ok = dir.join("clip.mp4");
        let expected_ok = dir.join("clip (1).mp4");
        std::fs::write(&dest_ok, b"antigo").unwrap();
        let pcts = Arc::new(Mutex::new(Vec::<u8>::new()));
        let pcts_cb = pcts.clone();
        let dest_chk = expected_ok.clone();
        let published_before_100 = Arc::new(AtomicBool::new(false));
        let pub_cb = published_before_100.clone();
        let reg = Arc::new(Registry::new());
        let stop = AtomicBool::new(false);
        let out = download_in(
            reg.clone(),
            s_ok.to_str().unwrap(),
            p_60.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_ok,
            1,
            &stop,
            Some(Box::new(move |p| {
                if p == 100 {
                    pub_cb.store(std::fs::read(&dest_chk).ok().as_deref() == Some(b"completo\n"), SeqCst);
                }
                pcts_cb.lock().unwrap().push(p);
            })),
        )
        .unwrap();
        assert_eq!(out, DownloadOutcome::Complete { path: expected_ok.clone(), kept_existing: true });
        assert_eq!(std::fs::read(&dest_ok).unwrap(), b"antigo");
        assert_eq!(std::fs::read(&expected_ok).unwrap(), b"completo\n");
        let seen = pcts.lock().unwrap().clone();
        assert_eq!(seen.last().copied(), Some(100));
        assert!(seen.contains(&99), "progresso deve passar por 99 antes de 100: {seen:?}");
        assert!(published_before_100.load(SeqCst), "100 só deve ser emitido após publicação do arquivo");
        let logged_args = std::fs::read_to_string(&args_log).unwrap();
        assert!(logged_args.contains("-map 0:v:0 -map 0:a:0?"), "faltou -map de vídeo/áudio: {logged_args}");

        // 2) Curto com destino existente preservado byte a byte
        let s_short = make_script(
            "ff_short.sh",
            "#!/bin/sh\nfor last in \"$@\"; do :; done\nprintf 'conteudo-curto-1' > \"$last\"\necho \"out_time_us=20000000\"\necho \"progress=end\"\nexit 0\n",
        );
        let dest_exist = dir.join("gravacao.mp4");
        let orig_bytes = b"\x00\x01original-intacto\xff";
        std::fs::write(&dest_exist, orig_bytes).unwrap();
        let pcts_s = Arc::new(Mutex::new(Vec::<u8>::new()));
        let pcts_scb = pcts_s.clone();
        let stop2 = AtomicBool::new(false);
        let out2 = download_in(
            reg.clone(),
            s_short.to_str().unwrap(),
            p_20.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_exist,
            1,
            &stop2,
            Some(Box::new(move |p| pcts_scb.lock().unwrap().push(p))),
        )
        .unwrap();
        let expected_p1 = dir.join("gravacao (parcial).mp4");
        assert_eq!(
            out2,
            DownloadOutcome::Partial {
                path: expected_p1.clone(),
                got_secs: Some(20),
                req_secs: 60,
            }
        );
        assert_eq!(std::fs::read(&dest_exist).unwrap(), orig_bytes, "destino existente deve ficar intacto byte a byte");
        assert_eq!(std::fs::read(&expected_p1).unwrap(), b"conteudo-curto-1");
        assert!(!pcts_s.lock().unwrap().contains(&100), "incompleto não pode emitir 100");
        let msg2 = out2.message();
        assert!(msg2.contains("incompleta") && msg2.contains("20s") && msg2.contains("1m00s") && msg2.contains(&expected_p1.display().to_string()), "{msg2}");

        // 3) Parcial já existente -> grava em (parcial 2) sem sobrescrever (parcial) nem destino
        let s_short2 = make_script(
            "ff_short2.sh",
            "#!/bin/sh\nfor last in \"$@\"; do :; done\nprintf 'conteudo-curto-2' > \"$last\"\necho \"out_time_us=15000000\"\necho \"progress=end\"\nexit 0\n",
        );
        let stop3 = AtomicBool::new(false);
        let out3 = download_in(
            reg.clone(),
            s_short2.to_str().unwrap(),
            p_15.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_exist,
            1,
            &stop3,
            None,
        )
        .unwrap();
        let expected_p2 = dir.join("gravacao (parcial 2).mp4");
        assert_eq!(
            out3,
            DownloadOutcome::Partial {
                path: expected_p2.clone(),
                got_secs: Some(15),
                req_secs: 60,
            }
        );
        assert_eq!(std::fs::read(&dest_exist).unwrap(), orig_bytes);
        assert_eq!(std::fs::read(&expected_p1).unwrap(), b"conteudo-curto-1");
        assert_eq!(std::fs::read(&expected_p2).unwrap(), b"conteudo-curto-2");

        // 4) Curto sem destino pré-existente
        let dest_new = dir.join("novo.mp4");
        let stop4 = AtomicBool::new(false);
        let out4 = download_in(
            reg.clone(),
            s_short.to_str().unwrap(),
            p_20.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_new,
            1,
            &stop4,
            None,
        )
        .unwrap();
        let expected_new_p = dir.join("novo (parcial).mp4");
        assert_eq!(
            out4,
            DownloadOutcome::Partial {
                path: expected_new_p.clone(),
                got_secs: Some(20),
                req_secs: 60,
            }
        );
        assert!(!dest_new.exists(), "destino não deve ser criado quando incompleto");
        assert_eq!(std::fs::read(&expected_new_p).unwrap(), b"conteudo-curto-1");

        // 5) Sem duração válida no ffprobe -> tratado como incompleto, destino preservado
        let s_no_us = make_script(
            "ff_no_us.sh",
            "#!/bin/sh\nfor last in \"$@\"; do :; done\nprintf 'sem-progresso' > \"$last\"\necho \"out_time_us=N/A\"\necho \"progress=end\"\nexit 0\n",
        );
        let dest_nous = dir.join("sem_tempo.mp4");
        std::fs::write(&dest_nous, b"manter").unwrap();
        let pcts_n = Arc::new(Mutex::new(Vec::<u8>::new()));
        let pcts_ncb = pcts_n.clone();
        let stop5 = AtomicBool::new(false);
        let out5 = download_in(
            reg.clone(),
            s_no_us.to_str().unwrap(),
            p_na.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_nous,
            1,
            &stop5,
            Some(Box::new(move |p| pcts_ncb.lock().unwrap().push(p))),
        )
        .unwrap();
        let expected_nous_p = dir.join("sem_tempo (parcial).mp4");
        assert_eq!(
            out5,
            DownloadOutcome::Partial {
                path: expected_nous_p.clone(),
                got_secs: None,
                req_secs: 60,
            }
        );
        assert_eq!(std::fs::read(&dest_nous).unwrap(), b"manter");
        assert_eq!(std::fs::read(&expected_nous_p).unwrap(), b"sem-progresso");
        assert!(!pcts_n.lock().unwrap().contains(&100));

        // 6) Pedido curto (3 s) completo -> não dá underflow na tolerância de 5 s
        let s_3s = make_script(
            "ff_3s.sh",
            "#!/bin/sh\nfor last in \"$@\"; do :; done\nprintf 'curto-3s-ok' > \"$last\"\necho \"out_time_us=3000000\"\necho \"progress=end\"\nexit 0\n",
        );
        let dest_3s = dir.join("curto3s.mp4");
        let pcts_3 = Arc::new(Mutex::new(Vec::<u8>::new()));
        let pcts_3cb = pcts_3.clone();
        let stop6 = AtomicBool::new(false);
        let out6 = download_secs_in(
            reg.clone(),
            s_3s.to_str().unwrap(),
            p_3.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_3s,
            3,
            &stop6,
            Some(Box::new(move |p| pcts_3cb.lock().unwrap().push(p))),
        )
        .unwrap();
        assert_eq!(out6, DownloadOutcome::Complete { path: dest_3s.clone(), kept_existing: false });
        assert_eq!(out6.message(), format!("Salvo em {}", dest_3s.display()));
        assert_eq!(std::fs::read(&dest_3s).unwrap(), b"curto-3s-ok");
        assert_eq!(pcts_3.lock().unwrap().last().copied(), Some(100));

        // 7) Vídeo curto (3s) com out_time_us longo (60s de áudio) -> preserva destino byte a byte e gera (parcial)
        let dest_trunc = dir.join("video_truncado.mp4");
        let orig_trunc = b"\x00\xffvideo-bom-existente\xfe";
        std::fs::write(&dest_trunc, orig_trunc).unwrap();
        let pcts_t = Arc::new(Mutex::new(Vec::<u8>::new()));
        let pcts_tcb = pcts_t.clone();
        let stop7 = AtomicBool::new(false);
        let out7 = download_in(
            reg.clone(),
            s_ok.to_str().unwrap(),
            p_3.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_trunc,
            1,
            &stop7,
            Some(Box::new(move |p| pcts_tcb.lock().unwrap().push(p))),
        )
        .unwrap();
        let expected_trunc_p = dir.join("video_truncado (parcial).mp4");
        assert_eq!(
            out7,
            DownloadOutcome::Partial {
                path: expected_trunc_p.clone(),
                got_secs: Some(3),
                req_secs: 60,
            }
        );
        assert_eq!(std::fs::read(&dest_trunc).unwrap(), orig_trunc);
        assert_eq!(std::fs::read(&expected_trunc_p).unwrap(), b"completo\n");
        assert!(!pcts_t.lock().unwrap().contains(&100));

        // 8) ffprobe com falha -> incerto, preserva destino e gera (parcial) com got_secs: None
        let dest_pfail = dir.join("probe_falho.mp4");
        std::fs::write(&dest_pfail, b"preservar-probe-falho").unwrap();
        let stop8 = AtomicBool::new(false);
        let out8 = download_in(
            reg.clone(),
            s_ok.to_str().unwrap(),
            p_fail.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_pfail,
            1,
            &stop8,
            None,
        )
        .unwrap();
        let expected_pfail = dir.join("probe_falho (parcial).mp4");
        assert_eq!(
            out8,
            DownloadOutcome::Partial {
                path: expected_pfail.clone(),
                got_secs: None,
                req_secs: 60,
            }
        );
        assert_eq!(std::fs::read(&dest_pfail).unwrap(), b"preservar-probe-falho");
        assert_eq!(std::fs::read(&expected_pfail).unwrap(), b"completo\n");

        // 9) Cancelamento durante ffprobe funciona e apaga temporário sem tocar no destino
        let probe_ready = dir.join("probe_ready");
        let p_slow = make_script(
            "fp_slow.sh",
            &format!("#!/bin/sh\necho ok > \"{}\"\nsleep 30\n", probe_ready.display()),
        );
        let dest_cancel_probe = dir.join("cancel_probe.mp4");
        std::fs::write(&dest_cancel_probe, b"intacto-cancel-probe").unwrap();
        let stop9 = Arc::new(AtomicBool::new(false));
        let stop9_bg = stop9.clone();
        let ready_bg = probe_ready.clone();
        let h_cancel = std::thread::spawn(move || {
            let start = Instant::now();
            while !ready_bg.exists() && start.elapsed() < Duration::from_secs(3) {
                std::thread::sleep(Duration::from_millis(10));
            }
            stop9_bg.store(true, SeqCst);
        });
        let t_cp = Instant::now();
        let err9 = download_in(
            reg.clone(),
            s_ok.to_str().unwrap(),
            p_slow.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_cancel_probe,
            1,
            &stop9,
            None,
        )
        .unwrap_err();
        h_cancel.join().unwrap();
        assert_eq!(err9, "Download cancelado");
        assert!(t_cp.elapsed() < Duration::from_secs(3));
        assert_eq!(std::fs::read(&dest_cancel_probe).unwrap(), b"intacto-cancel-probe");
        assert!(!dir.join("cancel_probe (parcial).mp4").exists());
        assert_eq!(reg.len(), 0);
        let sobras_cp = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .any(|e| e.file_name().to_string_lossy().ends_with(".tmp"));
        assert!(!sobras_cp, "temporário não deve sobrar após cancelamento durante ffprobe");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn publish_partial_sem_hard_link_reserva_e_shutdown_entre_ffmpeg_e_publicacao() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::AtomicUsize;

        let dir = private_dir().unwrap();

        // 3b) Colisão no ramo sem hard link (inclusive arquivo criado entre link_fn e publicação) preserva existente e usa próximo nome
        let dest = dir.join("clip.mp4");
        let tmp1 = dir.join(".skald-dl-p1.tmp");
        std::fs::write(&tmp1, b"novo-parcial").unwrap();
        let attempts = AtomicUsize::new(0);
        let p1 = publish_partial_with(
            &tmp1,
            &dest,
            |_, cand| {
                if attempts.fetch_add(1, SeqCst) == 0 {
                    std::fs::write(cand, b"existente-concorrente").unwrap();
                }
                Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
            },
            default_rename_noreplace,
        )
        .unwrap();
        assert_eq!(p1, dir.join("clip (parcial 2).mp4"));
        assert_eq!(std::fs::read(dir.join("clip (parcial).mp4")).unwrap(), b"existente-concorrente");
        assert_eq!(std::fs::read(&p1).unwrap(), b"novo-parcial");
        assert!(!tmp1.exists());

        // 3b/4) Se o temporário desaparecer no ramo sem hard link, retorna erro e nenhum arquivo vazio aparece
        let tmp_vanish = dir.join(".skald-dl-vanish.tmp");
        std::fs::write(&tmp_vanish, b"sumiu").unwrap();
        let res_vanish = publish_partial_with(
            &tmp_vanish,
            &dest,
            |t, _| {
                let _ = std::fs::remove_file(t);
                Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
            },
            default_rename_noreplace,
        );
        assert!(res_vanish.is_err());
        assert!(!dir.join("clip (parcial 3).mp4").exists(), "nenhum arquivo vazio pode aparecer");

        // Completo no ramo sem hard link: colisão preserva destino e usa (1); tmp ausente não cria arquivo vazio
        let dest_c = dir.join("completo_nolink.mp4");
        let tmp_c = dir.join(".skald-dl-c1.tmp");
        std::fs::write(&tmp_c, b"video-completo-nolink").unwrap();
        let c_attempts = AtomicUsize::new(0);
        let (c1, c1_kept) = publish_complete_no_replace_with(
            &tmp_c,
            &dest_c,
            |_, cand| {
                if c_attempts.fetch_add(1, SeqCst) == 0 {
                    std::fs::write(cand, b"\x00alheio-nolink\xff").unwrap();
                }
                Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
            },
            default_rename_noreplace,
        )
        .unwrap();
        assert_eq!(c1, dir.join("completo_nolink (1).mp4"));
        assert!(c1_kept, "houve colisão real (AlreadyExists)");
        assert_eq!(std::fs::read(&dest_c).unwrap(), b"\x00alheio-nolink\xff");
        assert_eq!(std::fs::read(&c1).unwrap(), b"video-completo-nolink");
        assert!(!tmp_c.exists());

        let tmp_cv = dir.join(".skald-dl-cv.tmp");
        std::fs::write(&tmp_cv, b"sumiu").unwrap();
        assert!(
            publish_complete_no_replace_with(
                &tmp_cv,
                &dest_c,
                |t, _| {
                    let _ = std::fs::remove_file(t);
                    Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
                },
                default_rename_noreplace,
            )
            .is_err()
        );
        assert!(!dir.join("completo_nolink (2).mp4").exists(), "nenhum arquivo vazio pode aparecer");

        // Ramo sem hard link e sem noreplace: usa nome aleatório com 16 hex e não toca em arquivo existente
        let dest_nr = dir.join("sem_noreplace.mp4");
        let orig_nr = b"\x00existente-sem-noreplace\xff";
        std::fs::write(&dest_nr, orig_nr).unwrap();
        let tmp_nr = dir.join(".skald-dl-nr.tmp");
        std::fs::write(&tmp_nr, b"video-aleatorio").unwrap();
        let (nr_out, nr_kept) = publish_complete_no_replace_with(
            &tmp_nr,
            &dest_nr,
            |_, _| Err(std::io::Error::from(std::io::ErrorKind::Unsupported)),
            |_, _| Err(std::io::Error::from(std::io::ErrorKind::Unsupported)),
        )
        .unwrap();
        let nr_name = nr_out.file_name().unwrap().to_str().unwrap();
        let hex = nr_name
            .strip_prefix("sem_noreplace ")
            .and_then(|s| s.strip_suffix(".mp4"))
            .expect("esperava sufixo com 16 hex");
        assert_eq!(hex.len(), 16, "sufixo hex inválido: {nr_name}");
        assert!(hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')), "sufixo não hex: {nr_name}");
        assert!(!nr_kept, "sem AlreadyExists não deve afirmar que manteve existente");
        assert_eq!(std::fs::read(&dest_nr).unwrap(), orig_nr, "arquivo existente não pode ser tocado");
        assert_eq!(std::fs::read(&nr_out).unwrap(), b"video-aleatorio");
        assert!(!tmp_nr.exists());

        // Ramo sem hard link e sem noreplace com destino livre: nome aleatório com kept_existing = false e mensagem "Salvo em ..."
        let dest_nr_free = dir.join("sem_noreplace_livre.mp4");
        let tmp_nr_free = dir.join(".skald-dl-nr-free.tmp");
        std::fs::write(&tmp_nr_free, b"video-livre").unwrap();
        let (nr_free_out, nr_free_kept) = publish_complete_no_replace_with(
            &tmp_nr_free,
            &dest_nr_free,
            |_, _| Err(std::io::Error::from(std::io::ErrorKind::Unsupported)),
            |_, _| Err(std::io::Error::from(std::io::ErrorKind::Unsupported)),
        )
        .unwrap();
        let nr_free_name = nr_free_out.file_name().unwrap().to_str().unwrap();
        let hex_free = nr_free_name
            .strip_prefix("sem_noreplace_livre ")
            .and_then(|s| s.strip_suffix(".mp4"))
            .expect("esperava sufixo com 16 hex");
        assert_eq!(hex_free.len(), 16, "sufixo hex inválido: {nr_free_name}");
        assert!(hex_free.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')), "sufixo não hex: {nr_free_name}");
        assert!(!nr_free_kept, "destino livre não deve sinalizar kept_existing");
        let msg_free = DownloadOutcome::Complete { path: nr_free_out.clone(), kept_existing: nr_free_kept }.message();
        assert_eq!(msg_free, format!("Salvo em {}", nr_free_out.display()));
        assert!(!dest_nr_free.exists());
        assert_eq!(std::fs::read(&nr_free_out).unwrap(), b"video-livre");
        assert!(!tmp_nr_free.exists());

        // Completo em destino livre onde outro arquivo surge durante o download -> preserva byte a byte e salva em (1)
        let fake_fp = dir.join("fp_done.sh");
        std::fs::write(&fake_fp, "#!/bin/sh\necho 60.000000\nexit 0\n").unwrap();
        std::fs::set_permissions(&fake_fp, std::fs::Permissions::from_mode(0o700)).unwrap();

        let dest_race = dir.join("livre_corrida.mp4");
        let alien_bytes = b"\x00\x01alheio-criado-durante-dl\xfe\xff";
        let alien_src = dir.join("alien_src.bin");
        std::fs::write(&alien_src, alien_bytes).unwrap();
        let fake_ff_race = dir.join("ff_race.sh");
        std::fs::write(
            &fake_ff_race,
            format!(
                "#!/bin/sh\nfor last in \"$@\"; do :; done\ncp \"{}\" \"{}\"\nprintf 'video-baixado-ok' > \"$last\"\necho \"out_time_us=60000000\"\necho \"progress=end\"\nexit 0\n",
                alien_src.display(),
                dest_race.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_ff_race, std::fs::Permissions::from_mode(0o700)).unwrap();

        let reg_race = Arc::new(Registry::new());
        let stop_race = AtomicBool::new(false);
        let out_race = download_in(
            reg_race.clone(),
            fake_ff_race.to_str().unwrap(),
            fake_fp.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_race,
            1,
            &stop_race,
            None,
        )
        .unwrap();
        let expected_race = dir.join("livre_corrida (1).mp4");
        assert_eq!(out_race, DownloadOutcome::Complete { path: expected_race.clone(), kept_existing: true });
        assert_eq!(
            out_race.message(),
            format!("O arquivo existente foi mantido. Salvo em {}", expected_race.display())
        );
        assert_eq!(std::fs::read(&dest_race).unwrap(), alien_bytes, "arquivo alheio deve ficar intacto byte a byte");
        assert_eq!(std::fs::read(&expected_race).unwrap(), b"video-baixado-ok");

        // Destino preexistente fica intacto byte a byte e o completo sai em (1) com a mensagem clara
        let fake_ff = dir.join("ff_done.sh");
        std::fs::write(
            &fake_ff,
            "#!/bin/sh\nfor last in \"$@\"; do :; done\nprintf 'baixado' > \"$last\"\necho \"out_time_us=60000000\"\necho \"progress=end\"\nexit 0\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_ff, std::fs::Permissions::from_mode(0o700)).unwrap();
        let dest_rep = dir.join("preexistente_sub.mp4");
        let orig_rep = b"\x00\x01versao-antiga\xfe\xff";
        std::fs::write(&dest_rep, orig_rep).unwrap();
        let stop_rep = AtomicBool::new(false);
        let out_rep = download_in(
            reg_race.clone(),
            fake_ff.to_str().unwrap(),
            fake_fp.to_str().unwrap(),
            "rtsp://cam/1",
            &dest_rep,
            1,
            &stop_rep,
            None,
        )
        .unwrap();
        let expected_rep = dir.join("preexistente_sub (1).mp4");
        assert_eq!(out_rep, DownloadOutcome::Complete { path: expected_rep.clone(), kept_existing: true });
        assert_eq!(
            out_rep.message(),
            format!("O arquivo existente foi mantido. Salvo em {}", expected_rep.display())
        );
        assert_eq!(std::fs::read(&dest_rep).unwrap(), orig_rep);
        assert_eq!(std::fs::read(&expected_rep).unwrap(), b"baixado");

        // 4) Shutdown do Registry entre o fim do ffmpeg e a publicação não deixa arquivo nenhum além dos preexistentes
        let sd_dir = dir.join("sd_isolado");
        std::fs::create_dir_all(&sd_dir).unwrap();
        let dest_sd = sd_dir.join("destino_shutdown.mp4");
        std::fs::write(&dest_sd, b"destino-preservado").unwrap();
        let tmp_sd = sd_dir.join(".skald-dl-shutdown.tmp");
        let reg = Arc::new(Registry::new());
        let stop = AtomicBool::new(false);
        let guard = run_download(reg.clone(), fake_ff.to_str().unwrap(), "rtsp://cam/1", &tmp_sd, 60, 120, &stop, None).unwrap();
        assert!(tmp_sd.exists(), "temporário deve existir ao fim do ffmpeg");
        assert_eq!(reg.len(), 1, "entrada deve permanecer registrada até a publicação");

        reg.shutdown_all();
        assert!(!tmp_sd.exists(), "shutdown_all deve apagar o temporário antes da publicação");
        assert_eq!(reg.len(), 0);
        let err = finalize_download(&reg, fake_fp.to_str().unwrap(), &tmp_sd, &dest_sd, &stop, 60).unwrap_err();
        drop(guard);
        assert_eq!(err, "Download cancelado");
        assert_eq!(std::fs::read(&dest_sd).unwrap(), b"destino-preservado");
        let remaining: Vec<String> = std::fs::read_dir(&sd_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(remaining, vec!["destino_shutdown.mp4".to_string()]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn m1_m2_spawn_and_register_nao_executa_apos_shutdown_e_limpa_antes_de_desregistrar() {
        let reg = Arc::new(Registry::new());
        let dir = private_dir().unwrap();
        let pl = dir.join("skald-playlist.m3u8");
        write_private_file(&pl, b"rtsp://u:p@1.2.3.4/1").unwrap();

        let dir_chk = dir.clone();
        let reg_chk = reg.clone();
        let checked = Arc::new(AtomicBool::new(false));
        let checked_cb = checked.clone();
        let h = spawn_mpv_prepared_in(
            reg.clone(),
            "true",
            move || Ok((Some(dir), Vec::new())),
            None,
            Some(Box::new(move || {
                assert!(!dir_chk.exists(), "diretório/playlist deve ser apagado antes do término");
                assert_eq!(reg_chk.len(), 0, "entrada já deve estar desregistrada");
                checked_cb.store(true, SeqCst);
            })),
            None,
        )
        .unwrap();
        h.join().unwrap();
        assert!(checked.load(SeqCst));

        // Após shutdown_all, closure de criação não é executado (não cria dir nem processo)
        reg.shutdown_all();
        let ran = Arc::new(AtomicBool::new(false));
        let ran_c = ran.clone();
        let res = spawn_mpv_prepared_in(
            reg.clone(),
            "true",
            move || {
                ran_c.store(true, SeqCst);
                Ok((None, Vec::new()))
            },
            None,
            None,
            None,
        );
        assert!(res.is_err());
        assert!(!ran.load(SeqCst), "fechamento não pode rodar após shutdown_all");
        assert_eq!(reg.len(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn m2_m9_snapshot_e_probe_encerrados_por_shutdown_all() {
        use std::os::unix::fs::PermissionsExt;
        let dir = private_dir().unwrap();
        let hang = dir.join("hang.sh");
        std::fs::write(&hang, "#!/bin/sh\nsleep 30\n").unwrap();
        std::fs::set_permissions(&hang, std::fs::Permissions::from_mode(0o700)).unwrap();

        // Snapshot preso é morto imediatamente por shutdown_all (não espera 8s)
        let reg_snap = Arc::new(Registry::new());
        let reg_snap_t = reg_snap.clone();
        let bin_s = hang.to_string_lossy().into_owned();
        let dest = dir.join("snap.jpg");
        let dest_t = dest.clone();
        let h_snap = std::thread::spawn(move || {
            snapshot_in(reg_snap_t, &bin_s, "rtsp://cam/1", &dest_t, || false)
        });
        let wait_reg = Instant::now();
        while reg_snap.len() == 0 && wait_reg.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(reg_snap.len(), 1, "snapshot deveria estar registrado");
        let t0 = Instant::now();
        reg_snap.shutdown_all();
        assert!(!h_snap.join().unwrap());
        assert!(t0.elapsed() < Duration::from_secs(2), "snapshot demorou após shutdown_all: {:?}", t0.elapsed());
        assert_eq!(reg_snap.len(), 0);
        // Após shutdown_all não cria novo processo
        let t_after = Instant::now();
        assert!(!snapshot_in(reg_snap.clone(), hang.to_str().unwrap(), "rtsp://cam/1", &dest, || false));
        assert!(t_after.elapsed() < Duration::from_millis(500));

        // Probe preso também é morto imediatamente por shutdown_all
        let reg_probe = Arc::new(Registry::new());
        let reg_probe_t = reg_probe.clone();
        let bin_p = hang.to_string_lossy().into_owned();
        let h_probe = std::thread::spawn(move || {
            probe_in(reg_probe_t, &bin_p, "rtsp://cam/1", 5, || false)
        });
        let wait_p = Instant::now();
        while reg_probe.len() == 0 && wait_p.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(reg_probe.len(), 1, "probe deveria estar registrado");
        let t1 = Instant::now();
        reg_probe.shutdown_all();
        assert!(!h_probe.join().unwrap());
        assert!(t1.elapsed() < Duration::from_secs(2), "probe demorou após shutdown_all: {:?}", t1.elapsed());
        assert_eq!(reg_probe.len(), 0);
        let t_after2 = Instant::now();
        assert!(!probe_in(reg_probe.clone(), hang.to_str().unwrap(), "rtsp://cam/1", 5, || false));
        assert!(t_after2.elapsed() < Duration::from_millis(500));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
