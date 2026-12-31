//! libmpv embutido: mpv renderiza num FBO/textura OpenGL do Slint (render API do mpv).
//! Roda na thread da UI (contexto GL corrente nos callbacks do rendering notifier).
use crate::{rtsp, MainWindow};
use glow::HasContext;
use slint::{ComponentHandle, GraphicsAPI, Model, RenderingState, Timer, TimerMode, VecModel, Weak};
use std::{
    cell::RefCell,
    collections::VecDeque,
    ffi::{c_char, c_int, c_void, CStr, CString},
    num::NonZeroU32,
    ptr,
    sync::{
        atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicUsize, Ordering::SeqCst},
        Mutex,
    },
    time::{Duration, Instant},
};

#[repr(C)] struct Param { typ: c_int, data: *mut c_void }
#[repr(C)] struct InitParams { get_proc_address: extern "C" fn(*mut c_void, *const c_char) -> *mut c_void, ctx: *mut c_void }
#[repr(C)] struct Fbo { fbo: c_int, w: c_int, h: c_int, internal_format: c_int }
#[repr(C)] struct MpvEvent { event_id: c_int, error: c_int, reply_userdata: u64, data: *mut c_void }
#[repr(C)] struct MpvEventStartFile { playlist_entry_id: i64 }
#[repr(C)] struct MpvEventEndFile {
    reason: c_int,
    error: c_int,
    playlist_entry_id: i64,
    playlist_insert_id: i64,
    playlist_insert_num_entries: c_int,
}

const MPV_EVENT_NONE: c_int = 0;
const MPV_EVENT_START_FILE: c_int = 6;
const MPV_EVENT_END_FILE: c_int = 7;
const MPV_EVENT_FILE_LOADED: c_int = 8;
const MPV_END_FILE_REASON_STOP: c_int = 2;
const MPV_RENDER_PARAM_BLOCK_FOR_TARGET_TIME: c_int = 12;

pub const MAX_MOSAICO: usize = 16;

#[link(name = "mpv")]
unsafe extern "C" {
    fn mpv_create() -> *mut c_void;
    fn mpv_initialize(h: *mut c_void) -> c_int;
    fn mpv_set_option_string(h: *mut c_void, n: *const c_char, v: *const c_char) -> c_int;
    fn mpv_command_string(h: *mut c_void, args: *const c_char) -> c_int;
    fn mpv_command(h: *mut c_void, args: *mut *const c_char) -> c_int;
    fn mpv_get_property_string(h: *mut c_void, n: *const c_char) -> *mut c_char;
    fn mpv_wait_event(h: *mut c_void, timeout: f64) -> *mut MpvEvent;
    fn mpv_free(p: *mut c_void);
    fn mpv_terminate_destroy(h: *mut c_void);
    fn mpv_render_context_create(res: *mut *mut c_void, h: *mut c_void, p: *mut Param) -> c_int;
    fn mpv_render_context_render(c: *mut c_void, p: *mut Param) -> c_int;
    fn mpv_render_context_update(c: *mut c_void) -> u64;
    fn mpv_render_context_set_update_callback(c: *mut c_void, cb: extern "C" fn(*mut c_void), d: *mut c_void);
    fn mpv_render_context_free(c: *mut c_void);
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TickAction {
    None,
    SignalLost,
    Reload(String),
}

#[derive(Clone, Debug)]
pub(crate) struct SlotWatchdog {
    pub active: bool,
    pub url: String,
    pub started_at: Instant,
    pub last_frame_at: Option<Instant>,
    pub last_pts: Option<f64>,
    pub failures: u32,
    pub no_signal: bool,
    pub next_retry_at: Option<Instant>,
    pub epoch: u64,
    pub confirmed: bool,
}

impl Default for SlotWatchdog {
    fn default() -> Self {
        Self {
            active: false,
            url: String::new(),
            started_at: Instant::now(),
            last_frame_at: None,
            last_pts: None,
            failures: 0,
            no_signal: false,
            next_retry_at: None,
            epoch: 0,
            confirmed: false,
        }
    }
}

impl SlotWatchdog {
    pub fn start(&mut self, url: String, now: Instant) -> u64 {
        self.active = true;
        self.url = url;
        self.started_at = now;
        self.last_frame_at = None;
        self.last_pts = None;
        self.failures = 0;
        self.no_signal = false;
        self.next_retry_at = None;
        self.epoch = self.epoch.wrapping_add(1);
        self.confirmed = false;
        self.epoch
    }

    pub fn stop(&mut self) {
        self.active = false;
        self.url.clear();
        self.last_frame_at = None;
        self.last_pts = None;
        self.failures = 0;
        self.no_signal = false;
        self.next_retry_at = None;
        self.epoch = self.epoch.wrapping_add(1);
        self.confirmed = false;
    }

    pub fn on_render(&mut self, now: Instant, render_ok: bool, pts: Option<f64>, path: Option<&str>) -> bool {
        if !self.active || !render_ok {
            return false;
        }
        if path != Some(self.url.as_str()) {
            return false;
        }
        let advanced = match (self.last_pts, pts) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(prev), Some(cur)) => (cur - prev).abs() > f64::EPSILON,
        };
        if !advanced {
            return false;
        }
        self.last_pts = pts;
        self.last_frame_at = Some(now);
        self.confirmed = true;
        self.failures = 0;
        self.no_signal = false;
        self.next_retry_at = None;
        true
    }

    pub fn on_end_file(&mut self, now: Instant, event_gen: u64) -> bool {
        if !self.active || event_gen != self.epoch {
            return false;
        }
        self.mark_failed(now)
    }

    fn mark_failed(&mut self, now: Instant) -> bool {
        if self.next_retry_at.is_some() {
            return false;
        }
        self.no_signal = true;
        self.failures = self.failures.saturating_add(1);
        self.next_retry_at = Some(now + rtsp::retry_delay(self.failures));
        true
    }

    pub fn tick(&mut self, now: Instant) -> TickAction {
        if !self.active {
            return TickAction::None;
        }
        if let Some(due) = self.next_retry_at {
            if now >= due {
                self.next_retry_at = None;
                self.started_at = now;
                self.last_frame_at = None;
                self.last_pts = None;
                self.confirmed = false;
                self.epoch = self.epoch.wrapping_add(1);
                return TickAction::Reload(self.url.clone());
            }
            return TickAction::None;
        }
        let ref_t = self.last_frame_at.unwrap_or(self.started_at);
        if now.saturating_duration_since(ref_t) >= Duration::from_secs(5) && self.mark_failed(now) {
            return TickAction::SignalLost;
        }
        TickAction::None
    }
}

#[derive(Default)]
pub(crate) struct SinglePlaylist {
    pub urls: Vec<String>,
    pub idx: usize,
    pub epoch: u64,
    pub device_name: String,
    pub channel_names: Vec<String>,
    pub single_cam: bool,
    pub show_info: bool,
    pub watchdog: SlotWatchdog,
}

impl SinglePlaylist {
    pub fn custom_channel_name(&self) -> Option<&str> {
        let ch_num = self.idx + 1;
        let name = self.channel_names.get(self.idx).map(String::as_str)?.trim();
        if name.is_empty() || name == format!("Canal {ch_num}") {
            None
        } else {
            Some(name)
        }
    }

    pub fn title(&self) -> String {
        if self.single_cam {
            return self.device_name.clone();
        }
        if let Some(ch_name) = self.custom_channel_name() {
            format!("{} — {} ({}/{})", self.device_name, ch_name, self.idx + 1, self.urls.len())
        } else {
            format!("{} — canal {}/{}", self.device_name, self.idx + 1, self.urls.len())
        }
    }

    pub fn loading_title(&self) -> String {
        if self.single_cam {
            return format!("{} — carregando…", self.device_name);
        }
        if let Some(ch_name) = self.custom_channel_name() {
            format!("{} — carregando {} ({}/{})", self.device_name, ch_name, self.idx + 1, self.urls.len())
        } else {
            format!("{} — carregando canal {}/{}", self.device_name, self.idx + 1, self.urls.len())
        }
    }

    pub fn set_play(&mut self, urls: &[String], start: usize, now: Instant) -> Result<String, String> {
        if urls.is_empty() || start >= urls.len() {
            return Err("canal inválido".into());
        }
        self.urls = urls.to_vec();
        self.idx = start;
        self.show_info = false;
        self.epoch = self.epoch.wrapping_add(1);
        self.watchdog.start(self.urls[start].clone(), now);
        Ok(self.urls[start].clone())
    }

    pub fn step_nav(&mut self, delta: i32, goto: Option<usize>, now: Instant) -> Result<(usize, usize, String), String> {
        if self.urls.is_empty() {
            return Err("nenhum canal ativo".into());
        }
        let next = match goto {
            Some(i) => {
                if i >= self.urls.len() {
                    return Err("canal inexistente".into());
                }
                i
            }
            None => (self.idx as isize + delta as isize).rem_euclid(self.urls.len() as isize) as usize,
        };
        self.idx = next;
        self.show_info = false;
        self.epoch = self.epoch.wrapping_add(1);
        self.watchdog.start(self.urls[next].clone(), now);
        Ok((next + 1, self.urls.len(), self.urls[next].clone()))
    }

    pub fn on_frame_rendered(&mut self, now: Instant, pts: Option<f64>, path: Option<&str>) -> Option<Option<String>> {
        let was_confirmed = self.watchdog.confirmed;
        if !self.watchdog.on_render(now, true, pts, path) {
            return None;
        }
        if !was_confirmed && !self.show_info {
            Some(Some(self.title()))
        } else {
            Some(None)
        }
    }
}

/// Ponteiro do get_proc_address do Slint, válido só durante cada callback do notifier.
static PROC: AtomicPtr<c_void> = AtomicPtr::new(ptr::null_mut());
static UI: Mutex<Option<Weak<MainWindow>>> = Mutex::new(None);
static FRAME: AtomicBool = AtomicBool::new(false);
/// true quando o render GL do mpv foi criado (senão o chamador usa mpv externo).
pub static AVAILABLE: AtomicBool = AtomicBool::new(false);
/// 0 = parado, 1 = player único (slot 0), 2 = mosaico (slots 1..=GRID_N).
static MODE: AtomicU8 = AtomicU8::new(0);
static GRID_N: AtomicUsize = AtomicUsize::new(0);
static GRID_COLS: AtomicUsize = AtomicUsize::new(1);
static GRID_ROWS: AtomicUsize = AtomicUsize::new(1);
static SINGLE: Mutex<Option<SinglePlaylist>> = Mutex::new(None);
static GRID_URLS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static GRID_WATCH: Mutex<Vec<SlotWatchdog>> = Mutex::new(Vec::new());
/// Fila de células do mosaico aguardando criação/abertura (no máximo 1 instância mpv nova por quadro).
static PENDING: Mutex<VecDeque<usize>> = Mutex::new(VecDeque::new());
static RETRY_CELL: Mutex<VecDeque<usize>> = Mutex::new(VecDeque::new());
/// Solicita destruição das instâncias extras do mosaico (índices >= 1) na thread de render.
static CLEANUP_GRID: AtomicBool = AtomicBool::new(false);
/// Altura (lógica) do cabeçalho do mosaico.
const GRID_HDR: f32 = 52.0;

type ProcFn<'a> = &'a dyn Fn(&CStr) -> *const c_void;

extern "C" fn get_proc(_: *mut c_void, name: *const c_char) -> *mut c_void {
    let p = PROC.load(SeqCst) as *const ProcFn;
    if p.is_null() { return ptr::null_mut(); }
    unsafe { (*p)(CStr::from_ptr(name)) as *mut c_void }
}

fn request_redraw() {
    let w = UI.lock().unwrap().clone();
    if let Some(w) = w { let _ = w.upgrade_in_event_loop(|ui| ui.window().request_redraw()); }
}

extern "C" fn on_update(_: *mut c_void) {
    FRAME.store(true, SeqCst);
    request_redraw();
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EntryFilter {
    stale_until: i64,
    active_id: Option<i64>,
    started: bool,
    stopped: bool,
}

impl EntryFilter {
    pub fn on_stop(&mut self) {
        if let Some(id) = self.active_id.take() {
            self.stale_until = self.stale_until.max(id);
        }
        self.started = false;
        self.stopped = true;
    }

    pub fn on_load(&mut self, expected_id: Option<i64>) {
        if let Some(id) = self.active_id.take() {
            self.stale_until = self.stale_until.max(id);
        }
        self.started = false;
        self.stopped = false;
        if let Some(id) = expected_id.filter(|&id| id > self.stale_until) {
            self.active_id = Some(id);
            self.stale_until = self.stale_until.max(id - 1);
        }
    }

    pub fn on_start_file(&mut self, entry_id: i64) -> bool {
        if self.stopped || entry_id <= self.stale_until {
            return false;
        }
        match self.active_id {
            Some(expected) if entry_id < expected => false,
            Some(_) | None => {
                self.active_id = Some(entry_id);
                self.started = true;
                true
            }
        }
    }

    pub fn on_end_file(&mut self, entry_id: i64, reason: c_int) -> bool {
        if self.stopped || entry_id <= self.stale_until {
            return false;
        }
        if self.active_id != Some(entry_id) {
            return false;
        }
        self.stale_until = self.stale_until.max(entry_id);
        self.active_id = None;
        self.started = false;
        reason != MPV_END_FILE_REASON_STOP
    }

    pub fn is_started(&self) -> bool {
        !self.stopped && self.started
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SlotStep {
    Loaded { idx: usize, ok: bool, retrying: bool },
    InitFailed { idx: usize },
}

pub(crate) fn step_mosaic_slots<T>(
    slots: &mut Vec<Option<T>>,
    urls: &[String],
    pending: &mut VecDeque<usize>,
    retry: &mut VecDeque<usize>,
    mut create: impl FnMut(usize) -> Option<T>,
    mut load: impl FnMut(usize, &mut T, &str) -> bool,
) -> (Vec<SlotStep>, bool) {
    if slots.len() <= urls.len() {
        slots.resize_with(urls.len() + 1, || None);
    }
    let mut created = false;
    let mut steps = Vec::new();
    for (queue, retrying) in [(&mut *pending, false), (&mut *retry, true)] {
        while let Some(&k) = queue.front() {
            let Some(u) = urls.get(k) else {
                queue.pop_front();
                continue;
            };
            if slots[k + 1].is_none() {
                if created {
                    break;
                }
                created = true;
                slots[k + 1] = create(k);
            }
            queue.pop_front();
            if let Some(g) = slots[k + 1].as_mut() {
                let ok = load(k, g, u);
                steps.push(SlotStep::Loaded { idx: k, ok, retrying });
            } else {
                steps.push(SlotStep::InitFailed { idx: k });
            }
        }
    }
    (steps, !pending.is_empty() || !retry.is_empty())
}

pub(crate) fn destroy_extra_slots<T>(slots: &mut Vec<Option<T>>, mut destroy: impl FnMut(T)) {
    if slots.len() > 1 {
        for g in slots.drain(1..).flatten() {
            destroy(g);
        }
    }
}

fn next_frame_ready(has_frame: &mut bool, updated: bool, render_ok: bool) -> Option<bool> {
    if updated {
        if render_ok {
            *has_frame = true;
            Some(true)
        } else if *has_frame {
            Some(false)
        } else {
            None
        }
    } else if *has_frame {
        Some(false)
    } else {
        None
    }
}

enum RenderOutcome {
    Frame(glow::Texture, bool),
    NotReady,
    SurfaceError,
}

struct Gl {
    gl: glow::Context,
    mpv: *mut c_void,
    rc: *mut c_void,
    tex: Option<glow::Texture>,
    fbo: Option<glow::Framebuffer>,
    size: (u32, u32),
    has_frame: bool,
    slot_gen: u64,
    loaded: bool,
    entry: EntryFilter,
}

thread_local! {
    static GL: RefCell<Vec<Option<Gl>>> = const { RefCell::new(Vec::new()) };
    static WATCH_TIMER: RefCell<Option<Timer>> = const { RefCell::new(None) };
}

fn image(t: glow::Texture, w: u32, h: u32) -> slint::Image {
    unsafe { slint::BorrowedOpenGLTextureBuilder::new_gl_2d_rgba_texture(t.0, (w, h).into()) }
        .origin(slint::BorrowedOpenGLTextureOrigin::TopLeft).build()
}

fn opt(h: *mut c_void, k: &str, v: &str) {
    let (k, v) = (CString::new(k).unwrap(), CString::new(v).unwrap());
    unsafe { mpv_set_option_string(h, k.as_ptr(), v.as_ptr()); }
}

fn prop_str(h: *mut c_void, name: &str) -> Option<String> {
    let n = CString::new(name).ok()?;
    unsafe {
        let p = mpv_get_property_string(h, n.as_ptr());
        if p.is_null() {
            return None;
        }
        let s = CStr::from_ptr(p).to_string_lossy().into_owned();
        mpv_free(p as *mut c_void);
        Some(s)
    }
}

/// Tempo do quadro na tela. `time-pos` e não `video-pts`, que o mpv não tem.
fn frame_pos(h: *mut c_void) -> Option<f64> {
    prop_str(h, "time-pos")?.parse().ok()
}

fn drain_events(g: &mut Gl) -> Option<u64> {
    let mut ended_gen = None;
    unsafe {
        loop {
            let ev = mpv_wait_event(g.mpv, 0.0);
            if ev.is_null() || (*ev).event_id == MPV_EVENT_NONE {
                break;
            }
            match (*ev).event_id {
                MPV_EVENT_START_FILE => {
                    let sf = (*ev).data as *const MpvEventStartFile;
                    if !sf.is_null() && g.entry.on_start_file((*sf).playlist_entry_id) {
                        g.loaded = false;
                        ended_gen = None;
                    }
                }
                MPV_EVENT_FILE_LOADED => {
                    if g.entry.is_started() {
                        g.loaded = true;
                    }
                }
                MPV_EVENT_END_FILE => {
                    let ef = (*ev).data as *const MpvEventEndFile;
                    if !ef.is_null() && g.entry.on_end_file((*ef).playlist_entry_id, (*ef).reason) {
                        ended_gen = Some(g.slot_gen);
                        g.loaded = false;
                    }
                }
                _ => {}
            }
        }
    }
    ended_gen
}

fn load_slot(g: &mut Gl, url: &str, epoch: u64) -> Result<(), String> {
    drain_events(g);
    g.entry.on_stop();
    cmd(g.mpv, "stop");
    g.loaded = false;
    g.has_frame = false;
    g.slot_gen = epoch;
    cmdv(g.mpv, &["loadfile", url, "replace"])?;
    let entry_id = prop_str(g.mpv, "playlist/0/id").and_then(|s| s.parse::<i64>().ok());
    g.entry.on_load(entry_id);
    Ok(())
}

fn destroy_gl(mut g: Gl) {
    unsafe {
        mpv_render_context_free(g.rc);
        mpv_terminate_destroy(g.mpv);
        if let Some(f) = g.fbo.take() { g.gl.delete_framebuffer(f); }
        if let Some(t) = g.tex.take() { g.gl.delete_texture(t); }
    }
}

fn setup(api: &GraphicsAPI<'_>) -> Option<Gl> {
    let GraphicsAPI::NativeOpenGL { get_proc_address } = api else { return None };
    let gl = unsafe { glow::Context::from_loader_function_cstr(|s| get_proc_address(s)) };
    unsafe {
        let h = mpv_create();
        if h.is_null() { return None; }
        for (k, v) in [("config", "no"), ("terminal", "no"), ("idle", "yes"), ("vo", "libmpv"), ("hwdec", "no"), ("rtsp-transport", "tcp"),
            ("profile", "low-latency"), ("vd-lavc-threads", "0"), ("vd-lavc-fast", "yes"), ("vd-lavc-skiploopfilter", "nonref"), ("cache", "yes"), ("cache-secs", "0.5"), ("demuxer-readahead-secs", "0.5"),
            ("demuxer-lavf-analyzeduration", "0"), ("demuxer-lavf-probesize", "32768"), ("input-default-bindings", "no"), ("input-vo-keyboard", "no"),
            ("osc", "no"), ("audio", "no"), ("keep-open", "always")] { opt(h, k, v); }
        if mpv_initialize(h) < 0 { mpv_terminate_destroy(h); return None; }
        let api_type = CString::new("opengl").unwrap();
        let mut init = InitParams { get_proc_address: get_proc, ctx: ptr::null_mut() };
        let mut p = [Param { typ: 1, data: api_type.as_ptr() as *mut c_void }, Param { typ: 2, data: &mut init as *mut _ as *mut c_void }, Param { typ: 0, data: ptr::null_mut() }];
        let mut rc = ptr::null_mut();
        if mpv_render_context_create(&mut rc, h, p.as_mut_ptr()) < 0 { mpv_terminate_destroy(h); return None; }
        mpv_render_context_set_update_callback(rc, on_update, ptr::null_mut());
        Some(Gl { gl, mpv: h, rc, tex: None, fbo: None, size: (0, 0), has_frame: false, slot_gen: 0, loaded: false, entry: EntryFilter::default() })
    }
}

fn resize(g: &mut Gl, w: u32, h: u32) -> bool {
    unsafe {
        if let Some(f) = g.fbo.take() { g.gl.delete_framebuffer(f); }
        if let Some(t) = g.tex.take() { g.gl.delete_texture(t); }
        g.size = (0, 0);
        g.has_frame = false;

        let prev_fbo = g.gl.get_parameter_i32(glow::FRAMEBUFFER_BINDING);
        let prev_tex = g.gl.get_parameter_i32(glow::TEXTURE_BINDING_2D);
        let nt = |v: i32| NonZeroU32::new(v as u32);

        let Ok(tex) = g.gl.create_texture() else {
            return false;
        };
        g.gl.bind_texture(glow::TEXTURE_2D, Some(tex));
        g.gl.tex_image_2d(glow::TEXTURE_2D, 0, glow::RGBA8 as i32, w as i32, h as i32, 0, glow::RGBA, glow::UNSIGNED_BYTE, glow::PixelUnpackData::Slice(None));
        g.gl.tex_parameter_i32(glow::TEXTURE_2D, glow::TEXTURE_MIN_FILTER, glow::LINEAR as i32);
        g.gl.tex_parameter_i32(glow::TEXTURE_2D, glow::TEXTURE_MAG_FILTER, glow::LINEAR as i32);

        let Ok(fbo) = g.gl.create_framebuffer() else {
            g.gl.bind_texture(glow::TEXTURE_2D, nt(prev_tex).map(glow::NativeTexture));
            g.gl.delete_texture(tex);
            return false;
        };
        g.gl.bind_framebuffer(glow::FRAMEBUFFER, Some(fbo));
        g.gl.framebuffer_texture_2d(glow::FRAMEBUFFER, glow::COLOR_ATTACHMENT0, glow::TEXTURE_2D, Some(tex), 0);
        let complete = g.gl.check_framebuffer_status(glow::FRAMEBUFFER) == glow::FRAMEBUFFER_COMPLETE;

        g.gl.bind_framebuffer(glow::FRAMEBUFFER, nt(prev_fbo).map(glow::NativeFramebuffer));
        g.gl.bind_texture(glow::TEXTURE_2D, nt(prev_tex).map(glow::NativeTexture));

        if !complete {
            g.gl.delete_framebuffer(fbo);
            g.gl.delete_texture(tex);
            return false;
        }
        (g.tex, g.fbo, g.size) = (Some(tex), Some(fbo), (w, h));
        true
    }
}

/// Renderiza o frame do mpv no FBO sem exibir textura recém-criada antes do 1º quadro.
fn render(g: &mut Gl, w: u32, h: u32) -> RenderOutcome {
    if ((w, h) != g.size || g.tex.is_none() || g.fbo.is_none()) && !resize(g, w, h) {
        return RenderOutcome::SurfaceError;
    }
    let (Some(tex), Some(fbo)) = (g.tex, g.fbo) else {
        return RenderOutcome::SurfaceError;
    };
    unsafe {
        if mpv_render_context_update(g.rc) & 1 == 0 {
            return match next_frame_ready(&mut g.has_frame, false, false) {
                Some(rendered) => RenderOutcome::Frame(tex, rendered),
                None => RenderOutcome::NotReady,
            };
        }
        let gl = &g.gl;
        let (prev_fbo, prev_prog, prev_tex, prev_unit, prev_vao, prev_buf) = (
            gl.get_parameter_i32(glow::FRAMEBUFFER_BINDING), gl.get_parameter_i32(glow::CURRENT_PROGRAM), gl.get_parameter_i32(glow::TEXTURE_BINDING_2D),
            gl.get_parameter_i32(glow::ACTIVE_TEXTURE), gl.get_parameter_i32(glow::VERTEX_ARRAY_BINDING), gl.get_parameter_i32(glow::ARRAY_BUFFER_BINDING));
        let mut vp = [0i32; 4]; gl.get_parameter_i32_slice(glow::VIEWPORT, &mut vp);
        let (blend, scissor, depth, stencil, cull) = (gl.is_enabled(glow::BLEND), gl.is_enabled(glow::SCISSOR_TEST), gl.is_enabled(glow::DEPTH_TEST), gl.is_enabled(glow::STENCIL_TEST), gl.is_enabled(glow::CULL_FACE));

        let mut f = Fbo { fbo: fbo.0.get() as c_int, w: w as c_int, h: h as c_int, internal_format: 0 };
        let mut flip: c_int = 0;
        let mut block_target_time: c_int = 0;
        let mut p = [
            Param { typ: 3, data: &mut f as *mut _ as *mut c_void },
            Param { typ: 4, data: &mut flip as *mut _ as *mut c_void },
            Param { typ: MPV_RENDER_PARAM_BLOCK_FOR_TARGET_TIME, data: &mut block_target_time as *mut _ as *mut c_void },
            Param { typ: 0, data: ptr::null_mut() },
        ];
        let rc_err = mpv_render_context_render(g.rc, p.as_mut_ptr());

        let nt = |v: i32| NonZeroU32::new(v as u32);
        gl.bind_framebuffer(glow::FRAMEBUFFER, nt(prev_fbo).map(glow::NativeFramebuffer));
        gl.use_program(nt(prev_prog).map(glow::NativeProgram));
        gl.active_texture(prev_unit as u32);
        gl.bind_texture(glow::TEXTURE_2D, nt(prev_tex).map(glow::NativeTexture));
        gl.bind_vertex_array(nt(prev_vao).map(glow::NativeVertexArray));
        gl.bind_buffer(glow::ARRAY_BUFFER, nt(prev_buf).map(glow::NativeBuffer));
        gl.viewport(vp[0], vp[1], vp[2], vp[3]);
        for (cap, on) in [(glow::BLEND, blend), (glow::SCISSOR_TEST, scissor), (glow::DEPTH_TEST, depth), (glow::STENCIL_TEST, stencil), (glow::CULL_FACE, cull)] {
            if on { gl.enable(cap) } else { gl.disable(cap) }
        }
        match next_frame_ready(&mut g.has_frame, true, rc_err >= 0) {
            Some(rendered) => RenderOutcome::Frame(tex, rendered),
            None => RenderOutcome::NotReady,
        }
    }
}

fn tick_watchdogs(ui: &MainWindow) {
    let mode = MODE.load(SeqCst);
    let now = Instant::now();
    if mode == 1 {
        GL.with(|c| {
            let mut v = c.borrow_mut();
            let Some(Some(g)) = v.first_mut() else { return };
            let ended_gen = drain_events(g);
            let mut sg = SINGLE.lock().unwrap();
            let Some(sp) = sg.as_mut() else { return };
            if let Some(ev_gen) = ended_gen && sp.watchdog.on_end_file(now, ev_gen) {
                ui.set_player_err(true);
                ui.set_player_msg("Sem imagem".into());
            }
            match sp.watchdog.tick(now) {
                TickAction::SignalLost => {
                    ui.set_player_err(true);
                    ui.set_player_msg("Sem imagem".into());
                }
                TickAction::Reload(url) => {
                    let _ = load_slot(g, &url, sp.watchdog.epoch);
                }
                TickAction::None => {}
            }
        });
    } else if mode == 2 {
        let n = GRID_N.load(SeqCst);
        GL.with(|c| {
            let mut v = c.borrow_mut();
            let mut gw = GRID_WATCH.lock().unwrap();
            let errs = ui.get_grid_errs();
            let msgs = ui.get_grid_msgs();
            for k in 0..n {
                let Some(wd) = gw.get_mut(k) else { continue };
                if let Some(Some(g)) = v.get_mut(k + 1) {
                    if let Some(ev_gen) = drain_events(g) && wd.on_end_file(now, ev_gen) {
                        errs.set_row_data(k, true);
                        msgs.set_row_data(k, "Sem imagem".into());
                    }
                    match wd.tick(now) {
                        TickAction::SignalLost => {
                            errs.set_row_data(k, true);
                            msgs.set_row_data(k, "Sem imagem".into());
                        }
                        TickAction::Reload(url) => {
                            let _ = load_slot(g, &url, wd.epoch);
                        }
                        TickAction::None => {}
                    }
                }
            }
        });
    }
}

/// Registra o rendering notifier e o timer periódico de vigilância. Retorna false se não for OpenGL.
pub fn init(ui: &MainWindow) -> bool {
    *UI.lock().unwrap() = Some(ui.as_weak());
    let w = ui.as_weak();
    let timer = Timer::default();
    let wt = ui.as_weak();
    timer.start(TimerMode::Repeated, Duration::from_millis(250), move || {
        if let Some(ui) = wt.upgrade() {
            tick_watchdogs(&ui);
        }
    });
    WATCH_TIMER.with(|t| *t.borrow_mut() = Some(timer));

    ui.window().set_rendering_notifier(move |state, api| {
        let GraphicsAPI::NativeOpenGL { get_proc_address } = api else { return };
        let pf: ProcFn = &**get_proc_address;
        PROC.store(&pf as *const ProcFn as *mut c_void, SeqCst);
        match state {
            RenderingState::RenderingSetup => GL.with(|c| {
                if let Some(g) = setup(api) {
                    AVAILABLE.store(true, SeqCst);
                    *c.borrow_mut() = vec![Some(g)];
                }
            }),
            RenderingState::BeforeRendering => {
                if CLEANUP_GRID.swap(false, SeqCst) {
                    GL.with(|c| destroy_extra_slots(&mut c.borrow_mut(), destroy_gl));
                }
                match MODE.load(SeqCst) {
                    1 => {
                        let Some(ui) = w.upgrade() else { PROC.store(ptr::null_mut(), SeqCst); return };
                        let s = ui.window().size();
                        if s.width == 0 || s.height == 0 { PROC.store(ptr::null_mut(), SeqCst); return; }
                        GL.with(|c| {
                            let mut v = c.borrow_mut();
                            let Some(Some(g)) = v.first_mut() else { return };
                            let ended_gen = drain_events(g);
                            let path = prop_str(g.mpv, "path");
                            let pts = frame_pos(g.mpv);
                            let now = Instant::now();
                            let mut sg = SINGLE.lock().unwrap();
                            let Some(sp) = sg.as_mut() else { return };
                            if let Some(ev_gen) = ended_gen && sp.watchdog.on_end_file(now, ev_gen) {
                                ui.set_player_err(true);
                                ui.set_player_msg("Sem imagem".into());
                            }
                            if path.as_deref() != Some(sp.watchdog.url.as_str()) {
                                ui.set_video(Default::default());
                                return;
                            }
                            match render(g, s.width, s.height) {
                                RenderOutcome::Frame(t, rendered) => {
                                    if rendered && let Some(maybe_title) = sp.on_frame_rendered(now, pts, path.as_deref()) {
                                        ui.set_video(image(t, s.width, s.height));
                                        if let Some(title) = maybe_title {
                                            ui.set_player_title(title.into());
                                        }
                                        ui.set_player_err(false);
                                        ui.set_player_msg("".into());
                                    } else if sp.watchdog.confirmed {
                                        ui.set_video(image(t, s.width, s.height));
                                    }
                                }
                                RenderOutcome::NotReady => {
                                    ui.set_video(Default::default());
                                }
                                RenderOutcome::SurfaceError => {
                                    ui.set_video(Default::default());
                                    ui.set_player_err(true);
                                    ui.set_player_msg("Falha ao criar superfície de vídeo".into());
                                }
                            }
                        });
                    }
                    2 => {
                        let Some(ui) = w.upgrade() else { PROC.store(ptr::null_mut(), SeqCst); return };
                        let s = ui.window().size();
                        let (cols, rows) = (GRID_COLS.load(SeqCst) as u32, GRID_ROWS.load(SeqCst) as u32);
                        let (tw, th) = (s.width / cols, s.height.saturating_sub((GRID_HDR * ui.window().scale_factor()) as u32) / rows);
                        if tw == 0 || th == 0 { PROC.store(ptr::null_mut(), SeqCst); return; }
                        let n = GRID_N.load(SeqCst);
                        let now = Instant::now();
                        let imgs_model = ui.get_grid_imgs();
                        let errs_model = ui.get_grid_errs();
                        let msgs_model = ui.get_grid_msgs();
                        let mut need_redraw = false;

                        GL.with(|c| {
                            let mut v = c.borrow_mut();
                            let mut gw = GRID_WATCH.lock().unwrap();
                            let g_urls = GRID_URLS.lock().unwrap();
                            let mut pending = PENDING.lock().unwrap();
                            let mut retry = RETRY_CELL.lock().unwrap();

                            let (steps, has_more) = step_mosaic_slots(
                                &mut v,
                                &g_urls,
                                &mut pending,
                                &mut retry,
                                |_| setup(api),
                                |k, g, u| {
                                    let epoch = gw.get_mut(k).map(|wd| wd.start(u.to_string(), now)).unwrap_or(0);
                                    load_slot(g, u, epoch).is_ok()
                                },
                            );
                            need_redraw = has_more;

                            for step in steps {
                                match step {
                                    SlotStep::Loaded { idx, ok: true, retrying } => {
                                        if retrying {
                                            errs_model.set_row_data(idx, false);
                                            msgs_model.set_row_data(idx, "Reconectando…".into());
                                        }
                                    }
                                    SlotStep::Loaded { idx, ok: false, .. } => {
                                        errs_model.set_row_data(idx, true);
                                        msgs_model.set_row_data(idx, "Falha ao carregar".into());
                                    }
                                    SlotStep::InitFailed { idx } => {
                                        errs_model.set_row_data(idx, true);
                                        msgs_model.set_row_data(idx, "Falha ao iniciar player".into());
                                    }
                                }
                            }

                            for k in 0..n {
                                let Some(wd) = gw.get_mut(k) else { continue };
                                let Some(Some(g)) = v.get_mut(k + 1) else {
                                    imgs_model.set_row_data(k, Default::default());
                                    if !pending.contains(&k) && !retry.contains(&k) {
                                        errs_model.set_row_data(k, true);
                                        if msgs_model.row_data(k).is_none_or(|m| m.is_empty()) {
                                            msgs_model.set_row_data(k, "Falha ao iniciar player".into());
                                        }
                                    }
                                    continue;
                                };
                                if let Some(ev_gen) = drain_events(g) && wd.on_end_file(now, ev_gen) {
                                    errs_model.set_row_data(k, true);
                                    msgs_model.set_row_data(k, "Sem imagem".into());
                                }
                                let path = prop_str(g.mpv, "path");
                                let pts = frame_pos(g.mpv);
                                if path.as_deref() != Some(wd.url.as_str()) {
                                    imgs_model.set_row_data(k, Default::default());
                                    continue;
                                }
                                match render(g, tw, th) {
                                    RenderOutcome::Frame(t, rendered) => {
                                        if rendered && wd.on_render(now, true, pts, path.as_deref()) {
                                            imgs_model.set_row_data(k, image(t, tw, th));
                                            errs_model.set_row_data(k, false);
                                            msgs_model.set_row_data(k, "".into());
                                        } else if wd.confirmed {
                                            imgs_model.set_row_data(k, image(t, tw, th));
                                        }
                                    }
                                    RenderOutcome::NotReady => {
                                        imgs_model.set_row_data(k, Default::default());
                                    }
                                    RenderOutcome::SurfaceError => {
                                        imgs_model.set_row_data(k, Default::default());
                                        errs_model.set_row_data(k, true);
                                        msgs_model.set_row_data(k, "Falha ao criar superfície de vídeo".into());
                                    }
                                }
                            }
                        });
                        if need_redraw {
                            request_redraw();
                        }
                    }
                    _ => {}
                }
            }
            RenderingState::RenderingTeardown => {
                AVAILABLE.store(false, SeqCst);
                CLEANUP_GRID.store(false, SeqCst);
                WATCH_TIMER.with(|t| *t.borrow_mut() = None);
                GL.with(|c| {
                    for g in c.borrow_mut().drain(..).flatten() {
                        destroy_gl(g);
                    }
                });
            }
            _ => {}
        }
        PROC.store(ptr::null_mut(), SeqCst);
    }).is_ok()
}

fn with_mpv<R>(f: impl FnOnce(*mut c_void) -> R) -> Option<R> {
    GL.with(|c| c.borrow().first().and_then(|g| g.as_ref()).map(|g| f(g.mpv)))
}

pub(crate) fn cmdv(h: *mut c_void, a: &[&str]) -> Result<(), String> {
    let mut c = Vec::with_capacity(a.len());
    for x in a {
        c.push(CString::new(*x).map_err(|e| format!("argumento mpv inválido: {e}"))?);
    }
    let mut p: Vec<*const c_char> = c.iter().map(|x| x.as_ptr()).chain([ptr::null()]).collect();
    let rc = unsafe { mpv_command(h, p.as_mut_ptr()) };
    if rc < 0 {
        Err(format!("erro ao comandar mpv ({rc})"))
    } else {
        Ok(())
    }
}

fn cmd(h: *mut c_void, s: &str) {
    if let Ok(s) = CString::new(s) {
        unsafe { mpv_command_string(h, s.as_ptr()); }
    }
}

pub fn set_device_name(name: &str, channel_names: Vec<String>, single_cam: bool) {
    let mut sg = SINGLE.lock().unwrap();
    let sp = sg.get_or_insert_with(SinglePlaylist::default);
    sp.device_name = name.to_string();
    sp.channel_names = channel_names;
    sp.single_cam = single_cam;
}

pub fn update_channel_names(channel_names: Vec<String>) -> Option<String> {
    let mut sg = SINGLE.lock().unwrap();
    let sp = sg.as_mut()?;
    sp.channel_names = channel_names;
    if sp.show_info {
        None
    } else if sp.watchdog.confirmed {
        Some(sp.title())
    } else {
        Some(sp.loading_title())
    }
}

pub fn loading_title() -> Option<String> {
    SINGLE.lock().unwrap().as_ref().map(SinglePlaylist::loading_title)
}

pub fn mark_info_shown() {
    if let Some(sp) = SINGLE.lock().unwrap().as_mut() {
        sp.show_info = true;
    }
}

pub fn current_channel() -> Option<(usize, usize)> {
    SINGLE.lock().unwrap().as_ref().map(|sp| (sp.idx + 1, sp.urls.len()))
}

/// Toca apenas a URL escolhida da lista (começando em `start`).
pub fn play(urls: &[String], start: usize) -> Result<(), String> {
    if !AVAILABLE.load(SeqCst) {
        return Err("player embutido indisponível".into());
    }
    let (url, epoch) = {
        let mut sg = SINGLE.lock().unwrap();
        let sp = sg.get_or_insert_with(SinglePlaylist::default);
        let url = sp.set_play(urls, start, Instant::now())?;
        (url, sp.watchdog.epoch)
    };
    if let Some(Some(ui)) = UI.lock().unwrap().as_ref().map(|w| w.upgrade()) {
        ui.set_video(Default::default());
        ui.set_player_err(false);
        ui.set_player_msg("Carregando…".into());
    }
    let res = GL.with(|c| {
        let mut v = c.borrow_mut();
        let g = v.first_mut().and_then(|o| o.as_mut())?;
        Some(load_slot(g, &url, epoch))
    })
    .ok_or_else(|| "instância mpv ausente".to_string())?;
    if res.is_ok() {
        FRAME.store(true, SeqCst);
        MODE.store(1, SeqCst);
    } else {
        stop();
    }
    res
}

pub fn stop() {
    let prev_mode = MODE.swap(0, SeqCst);
    GRID_N.store(0, SeqCst);
    PENDING.lock().unwrap().clear();
    RETRY_CELL.lock().unwrap().clear();
    if let Some(sp) = SINGLE.lock().unwrap().as_mut() {
        sp.watchdog.stop();
    }
    for wd in GRID_WATCH.lock().unwrap().iter_mut() {
        wd.stop();
    }
    GRID_URLS.lock().unwrap().clear();
    let has_extra = GL.with(|c| {
        let mut v = c.borrow_mut();
        for g in v.iter_mut().flatten() {
            g.entry.on_stop();
            cmd(g.mpv, "stop");
            g.loaded = false;
            g.has_frame = false;
        }
        v.len() > 1
    });
    if let Some(Some(ui)) = UI.lock().unwrap().as_ref().map(|w| w.upgrade()) {
        ui.set_video(Default::default());
        ui.set_grid_imgs(slint::ModelRc::new(VecModel::from(Vec::<slint::Image>::new())));
    }
    if prev_mode == 2 || has_extra {
        CLEANUP_GRID.store(true, SeqCst);
        request_redraw();
    }
}

/// Mosaico: até MAX_MOSAICO instâncias mpv, criadas aos poucos (máx. 1 por quadro).
pub fn play_grid(urls: Vec<String>, cols: usize, rows: usize) -> bool {
    if !AVAILABLE.load(SeqCst) || urls.is_empty() || urls.len() > MAX_MOSAICO { return false; }
    let n = urls.len();
    GRID_N.store(n, SeqCst);
    GRID_COLS.store(cols.max(1), SeqCst);
    GRID_ROWS.store(rows.max(1), SeqCst);
    *GRID_URLS.lock().unwrap() = urls;
    {
        let mut gw = GRID_WATCH.lock().unwrap();
        *gw = (0..n).map(|_| SlotWatchdog::default()).collect();
    }
    if let Some(Some(ui)) = UI.lock().unwrap().as_ref().map(|w| w.upgrade()) {
        ui.set_grid_imgs(slint::ModelRc::new(VecModel::from(vec![slint::Image::default(); n])));
        ui.set_grid_errs(slint::ModelRc::new(VecModel::from(vec![false; n])));
        ui.set_grid_msgs(slint::ModelRc::new(VecModel::from(vec![slint::SharedString::from("Carregando…"); n])));
    }
    *PENDING.lock().unwrap() = (0..n).collect();
    RETRY_CELL.lock().unwrap().clear();
    if MODE.swap(2, SeqCst) == 2 {
        CLEANUP_GRID.store(true, SeqCst);
    }
    on_update(ptr::null_mut());
    true
}

pub fn retry_grid_slot(idx: usize) {
    if MODE.load(SeqCst) == 2 && idx < GRID_N.load(SeqCst) {
        if !PENDING.lock().unwrap().contains(&idx) {
            let mut r = RETRY_CELL.lock().unwrap();
            if !r.contains(&idx) {
                r.push_back(idx);
            }
        }
        request_redraw();
    }
}

/// Navega na lista local: delta ±1 ou `Some(índice)`; carrega só a URL alvo.
pub fn nav(delta: i32, goto: Option<usize>) -> Result<(usize, usize), String> {
    let (pos, total, url, epoch) = {
        let mut sg = SINGLE.lock().unwrap();
        let sp = sg.as_mut().ok_or_else(|| "nenhum canal ativo".to_string())?;
        let (pos, total, url) = sp.step_nav(delta, goto, Instant::now())?;
        (pos, total, url, sp.watchdog.epoch)
    };
    if let Some(Some(ui)) = UI.lock().unwrap().as_ref().map(|w| w.upgrade()) {
        ui.set_video(Default::default());
        ui.set_player_err(false);
        ui.set_player_msg("Carregando…".into());
    }
    let res = GL.with(|c| {
        let mut v = c.borrow_mut();
        let g = v.first_mut().and_then(|o| o.as_mut())?;
        Some(load_slot(g, &url, epoch))
    })
    .ok_or_else(|| "instância mpv ausente".to_string())?;
    res?;
    Ok((pos, total))
}

/// Diagnóstico: codec, resolução, fps real e quadros perdidos.
pub fn info() -> String {
    with_mpv(|h| {
        let get = |n: &str| prop_str(h, n).unwrap_or_else(|| "?".into());
        let fps = get("estimated-vf-fps");
        let fps = fps.parse::<f64>().map(|f| format!("{f:.1}")).unwrap_or(fps);
        format!("{} {}x{} · {} fps · perdidos dec {} vo {} · hw {}", get("video-codec"), get("width"), get("height"), fps,
            get("decoder-frame-drop-count"), get("vo-drop-frame-count"), get("hwdec-current"))
    }).unwrap_or_default()
}

#[cfg(test)]
mod t {
    use super::*;

    /// O mpv ignora em silêncio propriedade inexistente: sem posição, nenhum quadro é confirmado e a tela fica preta.
    #[test]
    fn posicao_do_quadro_avanca_no_mpv_real() {
        let h = unsafe { mpv_create() };
        assert!(!h.is_null());
        for (k, v) in [("config", "no"), ("terminal", "no"), ("vo", "null"), ("audio", "no")] { opt(h, k, v); }
        assert!(unsafe { mpv_initialize(h) } >= 0);
        cmdv(h, &["loadfile", "av://lavfi:testsrc=rate=10", "replace"]).unwrap();
        let mut wd = SlotWatchdog::default();
        wd.start("av://lavfi:testsrc=rate=10".into(), Instant::now());
        let t0 = Instant::now();
        let mut frames = 0;
        while frames < 3 && t0.elapsed() < Duration::from_secs(10) {
            let path = prop_str(h, "path");
            if wd.on_render(Instant::now(), true, frame_pos(h), path.as_deref()) { frames += 1; }
            std::thread::sleep(Duration::from_millis(50));
        }
        unsafe { mpv_terminate_destroy(h) };
        assert_eq!(frames, 3);
    }

    #[test]
    fn e01_troca_rapida_e_eof_nao_trocam_canal() {
        let t0 = Instant::now();
        let mut sp = SinglePlaylist::default();
        let urls = vec!["rtsp://c/1".into(), "rtsp://c/2".into(), "rtsp://c/3".into(), "rtsp://c/4".into()];
        let u3 = sp.set_play(&urls, 2, t0).unwrap();
        assert_eq!(u3, "rtsp://c/3");
        let gen3 = sp.watchdog.epoch;

        // EOF no canal 3 não avança para canal 4
        assert!(sp.watchdog.on_end_file(t0 + Duration::from_secs(1), gen3));
        assert_eq!(sp.idx, 2);
        assert_eq!(sp.watchdog.url, "rtsp://c/3");

        // Troca rápida 3 -> 1 -> 2
        let (p1, _, _) = sp.step_nav(0, Some(0), t0 + Duration::from_secs(2)).unwrap();
        assert_eq!(p1, 1);
        let gen1 = sp.watchdog.epoch;
        let (p2, _, _) = sp.step_nav(1, None, t0 + Duration::from_secs(3)).unwrap();
        assert_eq!(p2, 2);

        // Evento atrasado do canal 1 ou quadro de outro path é descartado
        assert!(!sp.watchdog.on_end_file(t0 + Duration::from_secs(4), gen1));
        assert!(!sp.watchdog.on_render(t0 + Duration::from_secs(4), true, Some(1.0), Some("rtsp://c/1")));
        assert!(!sp.watchdog.confirmed);
        assert!(sp.watchdog.on_render(t0 + Duration::from_secs(4), true, Some(0.1), Some("rtsp://c/2")));
        assert!(sp.watchdog.confirmed);

        // Índice fora da faixa devolve erro sem alterar canal atual
        assert!(sp.step_nav(0, Some(99), t0 + Duration::from_secs(5)).is_err());
        assert_eq!(sp.idx, 1);
    }

    #[test]
    fn e01_primeira_abertura_preserva_nome_e_diagnostico_entre_quadros() {
        {
            let mut sg = SINGLE.lock().unwrap();
            *sg = None;
        }
        set_device_name("DVR Portaria", vec![], false);
        let t0 = Instant::now();
        let urls = vec!["rtsp://c/1".into(), "rtsp://c/2".into(), "rtsp://c/3".into()];
        let mut sg = SINGLE.lock().unwrap();
        let sp = sg.as_mut().expect("set_device_name deve inicializar SinglePlaylist");
        sp.set_play(&urls, 1, t0).unwrap();

        // Primeiro quadro confirmado traz o nome do dispositivo
        assert_eq!(
            sp.on_frame_rendered(t0 + Duration::from_millis(100), Some(0.1), Some("rtsp://c/2")),
            Some(Some("DVR Portaria — canal 2/3".into()))
        );
        // Após pedir diagnóstico, próximos quadros não sobrescrevem o título
        sp.show_info = true;
        assert_eq!(
            sp.on_frame_rendered(t0 + Duration::from_millis(200), Some(0.2), Some("rtsp://c/2")),
            Some(None)
        );
        // Troca de canal limpa show_info e volta a atualizar título no primeiro quadro
        sp.step_nav(1, None, t0 + Duration::from_millis(300)).unwrap();
        assert_eq!(
            sp.on_frame_rendered(t0 + Duration::from_millis(400), Some(0.1), Some("rtsp://c/3")),
            Some(Some("DVR Portaria — canal 3/3".into()))
        );

        // Canal com nome customizado exibe "DVR — Nome (pos/total)"
        sp.channel_names = vec!["Portaria".into(), "Canal 2".into(), "Entrada".into()];
        assert_eq!(sp.title(), "DVR Portaria — Entrada (3/3)");
        sp.step_nav(0, Some(1), t0 + Duration::from_millis(500)).unwrap();
        assert_eq!(sp.title(), "DVR Portaria — canal 2/3");

        // Câmera sozinha exibe apenas o nome do dispositivo
        sp.device_name = "Cam Frente".into();
        sp.single_cam = true;
        sp.set_play(&["rtsp://c/1".into()], 0, t0 + Duration::from_millis(600)).unwrap();
        assert_eq!(
            sp.on_frame_rendered(t0 + Duration::from_millis(700), Some(0.1), Some("rtsp://c/1")),
            Some(Some("Cam Frente".into()))
        );
    }

    #[test]
    fn e02_reload_apos_congelamento_zera_last_frame_at_para_abertura_lenta() {
        let t0 = Instant::now();
        let mut wd = SlotWatchdog::default();
        wd.start("rtsp://c/1".into(), t0);

        // Quadro válido em 1s e congelamento até 6s -> falha e agenda recarga em 7s
        assert!(wd.on_render(t0 + Duration::from_secs(1), true, Some(1.0), Some("rtsp://c/1")));
        assert_eq!(wd.tick(t0 + Duration::from_secs(6)), TickAction::SignalLost);
        assert_eq!(wd.tick(t0 + Duration::from_secs(7)), TickAction::Reload("rtsp://c/1".into()));

        // Abertura lenta (4s após recarga): não deve falhar imediatamente em 7.25s nem em 11s
        assert_eq!(wd.tick(t0 + Duration::from_secs(7) + Duration::from_millis(250)), TickAction::None);
        assert_eq!(wd.tick(t0 + Duration::from_secs(11)), TickAction::None);

        // Se ainda não vier quadro até 12s (5s após recarga), aí sim declara nova falha
        assert_eq!(wd.tick(t0 + Duration::from_secs(12)), TickAction::SignalLost);
    }

    #[test]
    fn e02_watchdog_pts_parado_redesenhos_eof_e_backoff() {
        let t0 = Instant::now();
        let mut wd = SlotWatchdog::default();
        wd.start("rtsp://c/1".into(), t0);

        // Redesenho repetido sem avanço de PTS não conta como quadro válido
        assert!(!wd.on_render(t0 + Duration::from_secs(1), true, None, Some("rtsp://c/1")));
        assert!(wd.on_render(t0 + Duration::from_secs(1), true, Some(10.0), Some("rtsp://c/1")));
        // TCP ativo mas PTS parado em 10.0 apesar de redesenhos
        assert!(!wd.on_render(t0 + Duration::from_secs(4), true, Some(10.0), Some("rtsp://c/1")));
        assert!(!wd.on_render(t0 + Duration::from_secs(5), true, Some(10.0), Some("rtsp://c/1")));

        // 5 s após último quadro válido -> Sem imagem e espera 1s
        assert_eq!(wd.tick(t0 + Duration::from_secs(6)), TickAction::SignalLost);
        assert!(wd.no_signal);
        assert_eq!(wd.tick(t0 + Duration::from_secs(6) + Duration::from_millis(500)), TickAction::None);
        assert_eq!(wd.tick(t0 + Duration::from_secs(7)), TickAction::Reload("rtsp://c/1".into()));

        // Falhas consecutivas: 2s, 4s, 8s, 16s, 30s, 30s
        let mut now = t0 + Duration::from_secs(7);
        for expected in [2u64, 4, 8, 16, 30, 30] {
            let g = wd.epoch;
            assert!(wd.on_end_file(now, g));
            assert_eq!(wd.tick(now + Duration::from_secs(expected - 1)), TickAction::None);
            now += Duration::from_secs(expected);
            assert_eq!(wd.tick(now), TickAction::Reload("rtsp://c/1".into()));
        }

        // Recuperação zera falhas
        assert!(wd.on_render(now + Duration::from_millis(200), true, Some(11.0), Some("rtsp://c/1")));
        assert!(!wd.no_signal);
        assert_eq!(wd.failures, 0);

        // Stop cancela watchdog
        wd.stop();
        assert_eq!(wd.tick(now + Duration::from_secs(100)), TickAction::None);
    }

    #[test]
    fn n03_slots_independentes_preservam_quarta_celula_e_permitem_retentativa() {
        let mut slots: Vec<Option<String>> = vec![Some("single".into())];
        let urls: Vec<String> = ["u1", "u2", "u3", "u4"].into_iter().map(String::from).collect();
        let mut pending: VecDeque<usize> = (0..urls.len()).collect();
        let mut retry: VecDeque<usize> = VecDeque::new();
        let mut watchdogs: Vec<SlotWatchdog> = (0..urls.len()).map(|_| SlotWatchdog::default()).collect();
        let t0 = Instant::now();

        let mut all_steps = Vec::new();
        for frame in 0..urls.len() {
            let mut created_in_frame = 0usize;
            let (steps, has_more) = step_mosaic_slots(
                &mut slots,
                &urls,
                &mut pending,
                &mut retry,
                |k| {
                    created_in_frame += 1;
                    // Simula falha de criação exatamente na 3ª célula (k == 2)
                    if k == 2 { None } else { Some(String::new()) }
                },
                |k, s, u| {
                    watchdogs[k].start(u.to_string(), t0);
                    *s = u.to_string();
                    true
                },
            );
            assert_eq!(created_in_frame, 1, "deve criar no máximo 1 instância por quadro");
            assert_eq!(has_more, frame + 1 < urls.len());
            all_steps.extend(steps);
        }

        assert_eq!(all_steps, vec![
            SlotStep::Loaded { idx: 0, ok: true, retrying: false },
            SlotStep::Loaded { idx: 1, ok: true, retrying: false },
            SlotStep::InitFailed { idx: 2 },
            SlotStep::Loaded { idx: 3, ok: true, retrying: false },
        ]);
        assert_eq!(slots[0].as_deref(), Some("single"));
        assert_eq!(slots[1].as_deref(), Some("u1"));
        assert_eq!(slots[2].as_deref(), Some("u2"));
        assert_eq!(slots[3], None);
        assert_eq!(slots[4].as_deref(), Some("u4"));
        assert!(watchdogs[0].active && watchdogs[1].active && !watchdogs[2].active && watchdogs[3].active);

        // Retentativa só no terceiro
        retry.push_back(2);
        let (steps, has_more) = step_mosaic_slots(
            &mut slots,
            &urls,
            &mut pending,
            &mut retry,
            |_| Some(String::new()),
            |k, s, u| {
                watchdogs[k].start(u.to_string(), t0);
                *s = u.to_string();
                true
            },
        );
        assert!(!has_more);
        assert_eq!(steps, vec![SlotStep::Loaded { idx: 2, ok: true, retrying: true }]);
        assert_eq!(slots[3].as_deref(), Some("u3"));
        assert!(watchdogs[2].active);
    }

    #[test]
    fn a2_limite_mosaico_e_criacao_incremental() {
        assert_eq!(MAX_MOSAICO, 16);
        let urls: Vec<String> = (0..MAX_MOSAICO).map(|i| format!("rtsp://c/{i}")).collect();
        let mut slots: Vec<Option<usize>> = vec![Some(999)];
        let mut pending: VecDeque<usize> = (0..urls.len()).collect();
        let mut retry: VecDeque<usize> = VecDeque::new();
        let mut frames = 0usize;
        loop {
            let mut created = 0usize;
            let (_, has_more) = step_mosaic_slots(
                &mut slots,
                &urls,
                &mut pending,
                &mut retry,
                |k| { created += 1; Some(k) },
                |_, _, _| true,
            );
            assert!(created <= 1);
            frames += 1;
            if !has_more { break; }
        }
        assert_eq!(frames, MAX_MOSAICO);
        assert_eq!(slots.len(), MAX_MOSAICO + 1);
        assert!(slots[1..].iter().enumerate().all(|(k, s)| *s == Some(k)));
    }

    #[test]
    fn b1_destroy_extra_slots_libera_indices_e_permite_reabrir() {
        let mut slots: Vec<Option<usize>> = vec![Some(0), Some(1), None, Some(3)];
        let mut destroyed = Vec::new();
        destroy_extra_slots(&mut slots, |v| destroyed.push(v));
        assert_eq!(destroyed, vec![1, 3]);
        assert_eq!(slots, vec![Some(0)]);

        // Reabrir mosaico recria slots >= 1 sem afetar slot 0
        let urls = vec!["u1".to_string(), "u2".to_string()];
        let mut pending: VecDeque<usize> = (0..2).collect();
        let mut retry = VecDeque::new();
        while step_mosaic_slots(&mut slots, &urls, &mut pending, &mut retry, |k| Some(k + 10), |_, _, _| true).1 {}
        assert_eq!(slots, vec![Some(0), Some(10), Some(11)]);
    }

    #[test]
    fn b15_filtro_playlist_entry_id_descarta_eventos_antigos() {
        assert_eq!(std::mem::size_of::<MpvEventStartFile>(), 8);
        assert_eq!(std::mem::offset_of!(MpvEventEndFile, playlist_entry_id), 8);

        let mut f = EntryFilter::default();
        // Canal 1 (entry 1)
        f.on_load(Some(1));
        assert!(f.on_start_file(1));
        assert!(f.is_started());
        // Troca rápida para canal 3 (pula entry 2)
        f.on_load(Some(2));
        f.on_load(Some(3));
        // Eventos atrasados dos arquivos 1 e 2 são descartados
        assert!(!f.on_end_file(1, 3));
        assert!(!f.on_start_file(2));
        assert!(!f.on_end_file(2, 3));
        // Arquivo atual (entry 3): STOP não marca erro, erro real (3 = EOF/4 = ERROR) marca
        assert!(f.on_start_file(3));
        assert!(!f.on_end_file(3, MPV_END_FILE_REASON_STOP));
        // Nova carga sem expected_id (fallback via START_FILE)
        f.on_load(None);
        assert!(!f.on_end_file(3, 4));
        assert!(f.on_start_file(4));
        assert!(f.on_end_file(4, 4));
    }

    #[test]
    fn b17_nao_mostra_textura_antes_do_primeiro_quadro() {
        let mut has_frame = false;
        assert_eq!(next_frame_ready(&mut has_frame, false, false), None);
        assert_eq!(next_frame_ready(&mut has_frame, true, false), None);
        assert!(!has_frame);
        assert_eq!(next_frame_ready(&mut has_frame, true, true), Some(true));
        assert!(has_frame);
        assert_eq!(next_frame_ready(&mut has_frame, false, false), Some(false));
    }
}
