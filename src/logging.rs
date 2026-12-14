use std::fs::{File, OpenOptions};
use std::io::{self, IsTerminal, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

use tracing_subscriber::fmt::MakeWriter;

use crate::config::LoggingConfig;
use crate::error::{Error, Result};

#[derive(Clone)]
struct SharedFileWriter {
    inner: Arc<Mutex<File>>,
}

impl SharedFileWriter {
    fn open(path: &Path) -> Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(file)),
        })
    }
}

struct LockedFileWriter<'a> {
    guard: std::sync::MutexGuard<'a, File>,
}

impl Write for LockedFileWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.guard.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.guard.flush()
    }
}

impl<'a> MakeWriter<'a> for SharedFileWriter {
    type Writer = LockedFileWriter<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        let guard = match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        LockedFileWriter { guard }
    }
}

pub fn init(config: &LoggingConfig) -> Result<()> {
    let level = config.level.as_tracing_level();

    match &config.file {
        Some(path) => {
            let writer = SharedFileWriter::open(path)?;
            tracing_subscriber::fmt()
                .with_max_level(level)
                .json()
                .with_writer(writer)
                .with_ansi(false)
                .try_init()
                .map_err(|error| {
                    Error::Message(format!("failed to initialize logging: {error}"))
                })?;
        }
        None => {
            tracing_subscriber::fmt()
                .with_max_level(level)
                .with_writer(io::stderr)
                .with_ansi(io::stderr().is_terminal())
                .try_init()
                .map_err(|error| {
                    Error::Message(format!("failed to initialize logging: {error}"))
                })?;
        }
    }

    Ok(())
}
