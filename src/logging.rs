use crate::config::{Config, LogOutput};
use anyhow::Result;
use chrono::{NaiveDate, Utc};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};
use tracing_subscriber::{EnvFilter, fmt::writer::BoxMakeWriter};

struct DailyLog {
    root: PathBuf,
    days: u32,
    date: NaiveDate,
    file: File,
}
impl DailyLog {
    fn open(root: &Path, days: u32, date: NaiveDate) -> io::Result<Self> {
        fs::create_dir_all(root)?;
        if days > 0 {
            for entry in fs::read_dir(root)? {
                let entry = entry?;
                let name = entry.file_name();
                let expired = name
                    .to_str()
                    .and_then(|s| s.strip_prefix("piyowa-")?.strip_suffix(".log"))
                    .and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
                    .is_some_and(|day| (date - day).num_days() >= i64::from(days));
                if expired && entry.file_type()?.is_file() {
                    match fs::remove_file(entry.path()) {
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        result => result?,
                    }
                }
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join(format!("piyowa-{date}.log")))?;
        Ok(Self {
            root: root.to_owned(),
            date,
            file,
            days,
        })
    }
}
impl Write for DailyLog {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let date = Utc::now().date_naive();
        if date != self.date {
            *self = Self::open(&self.root, self.days, date)?;
        }
        self.file.write(data)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

pub fn init(cfg: &Config, serving: bool) -> Result<()> {
    let sink = match if serving {
        cfg.logging.output
    } else {
        LogOutput::Stderr
    } {
        LogOutput::Stdout => BoxMakeWriter::new(io::stdout),
        LogOutput::Stderr => BoxMakeWriter::new(io::stderr),
        LogOutput::File => BoxMakeWriter::new(Mutex::new(DailyLog::open(
            &cfg.instance.data_path.join("logs"),
            cfg.logging.retention_days,
            Utc::now().date_naive(),
        )?)),
    };
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_env_filter(EnvFilter::try_new(&cfg.logging.level)?)
        .with_writer(sink)
        .init();
    Ok(())
}
