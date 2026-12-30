use std::path::PathBuf;
use std::process::Command;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};

#[cfg(windows)]
use std::os::windows::process::CommandExt;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Cria um `Command`. No Windows aplica `CREATE_NO_WINDOW` para
/// não abrir consoles próprios a cada ffprobe/ffmpeg/mpv (W4).
pub fn cmd(program: &str) -> Command {
    #[cfg(windows)]
    {
        let mut c = Command::new(program);
        c.creation_flags(CREATE_NO_WINDOW);
        c
    }
    #[cfg(unix)]
    {
        Command::new(program)
    }
}

#[derive(Clone)]
pub(crate) enum Cleanup {
    Dir(PathBuf),
    File(PathBuf),
}

impl Cleanup {
    pub(crate) fn run(&self) {
        match self {
            Cleanup::Dir(d) => {
                let _ = std::fs::remove_dir_all(d);
            }
            Cleanup::File(f) => {
                let _ = std::fs::remove_file(f);
            }
        }
    }
}

pub(crate) struct Entry {
    pub(crate) child: Mutex<Option<std::process::Child>>,
    cleanup: Mutex<Option<Cleanup>>,
}

impl Entry {
    pub(crate) fn run_cleanup(&self) {
        let mut guard = self.cleanup.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = guard.take() {
            c.run();
        }
    }
}

struct State {
    shutting_down: bool,
    entries: Vec<Arc<Entry>>,
}

pub(crate) struct Registry {
    shutting_down: AtomicBool,
    state: Mutex<State>,
}

impl Registry {
    pub(crate) fn new() -> Self {
        Self {
            shutting_down: AtomicBool::new(false),
            state: Mutex::new(State {
                shutting_down: false,
                entries: Vec::new(),
            }),
        }
    }

    /// Executa `create` segurando o Mutex do registro para criar temporários e
    /// processo já registrados (M1/M2). Se o encerramento começou, não executa
    /// `create` e retorna `Ok(None)`.
    pub(crate) fn spawn_and_register<F, T, E>(
        &self,
        create: F,
    ) -> Result<Option<(Arc<Entry>, T)>, E>
    where
        F: FnOnce() -> Result<(std::process::Child, Option<Cleanup>, T), E>,
    {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.shutting_down {
            return Ok(None);
        }
        let (child, cleanup, extra) = create()?;
        let e = Arc::new(Entry {
            child: Mutex::new(Some(child)),
            cleanup: Mutex::new(cleanup),
        });
        st.entries.push(e.clone());
        Ok(Some((e, extra)))
    }

    pub(crate) fn unregister(&self, entry: &Arc<Entry>) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.entries.retain(|x| !Arc::ptr_eq(x, entry));
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    #[cfg(all(test, unix))]
    pub(crate) fn len(&self) -> usize {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).entries.len()
    }

    /// Encerra todos os filhos registrados e remove seus temporários (M2).
    pub(crate) fn shutdown_all(&self) {
        let entries = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.shutting_down = true;
            self.shutting_down.store(true, Ordering::SeqCst);
            std::mem::take(&mut st.entries)
        };
        for e in entries {
            if let Some(mut c) = e.child.lock().unwrap_or_else(|e| e.into_inner()).take() {
                let _ = c.kill();
                let _ = c.wait();
            }
            e.run_cleanup();
        }
    }
}

static GLOBAL: OnceLock<Arc<Registry>> = OnceLock::new();

pub(crate) fn global() -> Arc<Registry> {
    GLOBAL.get_or_init(|| Arc::new(Registry::new())).clone()
}

/// Encerra todos os filhos registrados no registro global (M2).
pub(crate) fn shutdown_all() {
    global().shutdown_all();
}
