use crate::model::Device;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::{Command, Stdio},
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

fn wait(mut c: std::process::Child, secs: u64) -> Option<std::process::ExitStatus> {
    let t = Instant::now();
    loop {
        if let Ok(Some(s)) = c.try_wait() { return Some(s); }
        if t.elapsed() > Duration::from_secs(secs) { let _ = c.kill(); let _ = c.wait(); return None; }
        std::thread::sleep(Duration::from_millis(40));
    }
}

pub fn probe(url: &str, secs: u64) -> bool {
    let Ok(mut c) = Command::new("ffprobe").args(["-rtsp_transport", "tcp", "-v", "error", "-rw_timeout", &(secs * 1_000_000).to_string(),
        "-analyzeduration", "750000", "-probesize", "65536", "-select_streams", "v:0", "-show_entries", "stream=codec_name", "-of", "default=nw=1", url])
        .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn() else { return false };
    let out = c.stdout.take();
    let h = std::thread::spawn(move || { use std::io::Read; let mut s = String::new(); if let Some(mut o) = out { let _ = o.read_to_string(&mut s); } s });
    wait(c, secs + 3);
    h.join().unwrap_or_default().contains("codec_name=")
}

pub(crate) fn build_mpv_args(url: &str, live: bool, extra: &[String], script: Option<&Path>) -> Vec<String> {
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
    a.push(url.into());
    a
}

pub(crate) fn spawn_mpv_with(bin: &str, args: &[String], cleanup_dir: Option<PathBuf>) -> Result<std::thread::JoinHandle<()>, String> {
    match Command::new(bin)
        .args(args)
        .env_remove("WAYLAND_DISPLAY")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(child) => Ok(std::thread::spawn(move || {
            #[cfg(test)]
            let _ = wait(child, 2);
            #[cfg(not(test))]
            let _ = { let mut child = child; child.wait() };
            if let Some(d) = cleanup_dir {
                let _ = std::fs::remove_dir_all(&d);
            }
        })),
        Err(e) => {
            if let Some(d) = cleanup_dir {
                let _ = std::fs::remove_dir_all(&d);
            }
            Err(format!("mpv: {e}"))
        }
    }
}

pub fn play_mpv(url: &str, live: bool, extra: &[String]) -> Result<(), String> {
    let (dir, script) = if live {
        let d = private_dir().map_err(|e| format!("mpv: {e}"))?;
        let s = d.join("watchdog.lua");
        if let Err(e) = std::fs::write(&s, WATCHDOG_LUA) {
            let _ = std::fs::remove_dir_all(&d);
            return Err(format!("mpv: {e}"));
        }
        (Some(d), Some(s))
    } else {
        (None, None)
    };
    let a = build_mpv_args(url, live, extra, script.as_deref());
    spawn_mpv_with("mpv", &a, dir).map(|_| ())
}

pub(crate) fn snapshot_with(bin: &str, url: &str, dest: &Path) -> bool {
    let _ = std::fs::remove_file(dest);
    let Ok(c) = Command::new(bin)
        .args(["-nostdin", "-y", "-rtsp_transport", "tcp", "-analyzeduration", "500000", "-probesize", "524288", "-i", url, "-vframes", "1", "-q:v", "5", "-f", "image2"])
        .arg(dest)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn() else { return false };
    let ok = wait(c, 8).is_some_and(|s| s.success());
    if !ok {
        let _ = std::fs::remove_file(dest);
        return false;
    }
    dest.metadata().map(|m| m.len() > 0).unwrap_or(false)
}

pub fn snapshot(url: &str, dest: &Path) -> bool {
    snapshot_with("ffmpeg", url, dest)
}

pub(crate) fn download_with(bin: &str, url: &str, dest: &Path, minutes: u32) -> bool {
    let Some(secs) = duration_secs(minutes) else { return false };
    let Some(timeout) = secs.checked_mul(3).and_then(|v| v.checked_add(60)) else { return false };
    let Ok(c) = Command::new(bin)
        .args(["-nostdin", "-y", "-rtsp_transport", "tcp", "-i", url, "-t", &secs.to_string(), "-c", "copy", "-movflags", "+faststart"])
        .arg(dest)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn() else { return false };
    wait(c, timeout).map(|s| s.success()).unwrap_or(false) && dest.metadata().map(|m| m.len() > 0).unwrap_or(false)
}

pub fn download(url: &str, dest: &Path, minutes: u32) -> bool {
    download_with("ffmpeg", url, dest, minutes)
}

pub(crate) fn titles_path(conf: &Path, d: &Device) -> std::path::PathBuf {
    let n: String = d.name.chars().map(|c| if c.is_ascii_alphanumeric() || "_.-".contains(c) { c } else { '_' }).collect();
    conf.join(format!("{n}.titles"))
}

pub fn load_titles(conf: &Path, d: &Device) -> BTreeMap<u32, String> {
    std::fs::read_to_string(titles_path(conf, d)).unwrap_or_default().lines()
        .filter_map(|l| { let (a, b) = l.split_once('|')?; Some((a.trim().parse().ok()?, b.trim().to_string())) }).collect()
}

pub fn save_title(conf: &Path, d: &Device, ch: u32, name: &str) {
    let mut t = load_titles(conf, d);
    t.insert(ch, name.into());
    let s: String = t.iter().map(|(k, v)| format!("{k}|{v}\n")).collect();
    let _ = std::fs::write(titles_path(conf, d), s);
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
    a.push(format!("--input-conf={}", conf.display()));
    a.push(format!("--script={}", script.display()));
    a.push(format!("--playlist-start={start}"));
    a.extend_from_slice(urls);
    Ok((dir, a))
}

/// Live de todos os canais numa só janela mpv: ←/→ (ou PgUp/PgDn, < >) trocam de canal; 1-9 pulam direto.
pub fn play_live_list(urls: &[String], start: usize) -> Result<(), String> {
    let (dir, a) = prepare_live_list(urls, start, None)?;
    spawn_mpv_with("mpv", &a, Some(dir)).map(|_| ())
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
        assert!(!download_with("false", "rtsp://x", Path::new("/nonexistent/out.mp4"), 0));
        assert!(!download_with("false", "rtsp://x", Path::new("/nonexistent/out.mp4"), 1441));
        assert!(!download_with("false", "rtsp://x", Path::new("/nonexistent/out.mp4"), u32::MAX));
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
        assert!(spawn_mpv_with("/bin/nonexistent-mpv-binary", &args, Some(p_dir.clone())).is_err());
        assert!(!p_dir.exists());

        // saída após término limpa sem afetar arquivo preexistente
        let (p_dir2, args2) = prepare_live_list(&["rtsp://a/1".into()], 0, Some(&base)).unwrap();
        let h = spawn_mpv_with("true", &args2, Some(p_dir2.clone())).unwrap();
        h.join().unwrap();
        assert!(!p_dir2.exists());
        assert_eq!(std::fs::read(&pre).unwrap(), b"manter");

        let lento = private_dir_in(&base).unwrap();
        let inicio = Instant::now();
        spawn_mpv_with("sleep", &["8".into()], Some(lento.clone())).unwrap().join().unwrap();
        assert!(inicio.elapsed() < Duration::from_secs(6));
        assert!(!lento.exists());

        // playback gravado não carrega watchdog ao vivo
        let rec = build_mpv_args("rtsp://a/rec", false, &[], None);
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
        assert!(download_with(script.to_str().unwrap(), "rtsp://cam/1", &dl_ok, 2));

        let logged = std::fs::read_to_string(&log).unwrap();
        for line in logged.lines() {
            assert!(line.contains("STDIN=0"), "stdin não estava em EOF: {line}");
            assert!(line.contains("-nostdin"), "faltou -nostdin: {line}");
        }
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
        let child = Command::new("mpv")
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
}
