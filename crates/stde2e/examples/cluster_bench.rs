use std::{
    fs::{self, OpenOptions},
    io::{self, BufRead},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Instant,
};

use clap::{Parser, Subcommand};
use stde2e::io::{Read as TracedRead, Write as TracedWrite};
use trace2e_core::traceability::infrastructure::naming::Resource;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Check,
    Receive { address: SocketAddr, sources: usize, output: PathBuf },
    Send { address: SocketAddr, prefix: PathBuf, files: usize },
    Inspect { file: PathBuf },
    Measure { file: PathBuf, warmup: usize, samples: usize },
    Remove { file: PathBuf },
}

fn say_ready() -> io::Result<()> {
    println!("READY");
    io::Write::flush(&mut io::stdout())
}

fn receive(
    address: SocketAddr,
    sources: usize,
    output: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = stde2e::net::TcpListener::bind(address)?;
    let mut output = stde2e::fs::File::create_new(output)?;
    say_ready()?;
    for _ in 0..sources {
        let (mut stream, _) = listener.accept()?;
        let mut byte = [0];
        TracedRead::read_exact(&mut stream, &mut byte)?;
    }
    TracedWrite::write_all(&mut output, b"x")?;
    Ok(())
}

struct SourceFiles(Vec<PathBuf>);

impl SourceFiles {
    fn remove_all(&mut self) -> io::Result<()> {
        while let Some(path) = self.0.pop() {
            if let Err(error) = fs::remove_file(&path) {
                self.0.push(path);
                return Err(error);
            }
        }
        Ok(())
    }
}

impl Drop for SourceFiles {
    fn drop(&mut self) {
        if let Err(error) = self.remove_all() {
            eprintln!("failed to remove source files: {error}");
        }
    }
}

fn send(
    address: SocketAddr,
    prefix: &Path,
    files: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut created = SourceFiles(Vec::new());
    for index in 0..files {
        let path = PathBuf::from(format!("{}-{index}", prefix.display()));
        let mut file = OpenOptions::new().write(true).create_new(true).open(&path)?;
        created.0.push(path.clone());
        io::Write::write_all(&mut file, b"x")?;
        drop(file);
        let mut file = stde2e::fs::File::open(&path)?;
        TracedRead::read_exact(&mut file, &mut [0])?;
    }
    let mut stream = stde2e::net::TcpStream::connect(address)?;
    TracedWrite::write_all(&mut stream, b"x")?;
    created.remove_all()?;
    Ok(())
}

fn inspect(file: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let path = fs::canonicalize(file)?;
    let path = path.to_str().ok_or("file path is not UTF-8")?;
    for group in trace2e_client::o2m::get_references(Resource::new_file(path.to_owned()))? {
        for resource in group.resources {
            let resource: Resource = resource.into();
            let (kind, name) = match resource.path() {
                Some(path) => ("file", path),
                None => ("other", ""),
            };
            if group.node.contains(['\t', '\n']) || name.contains(['\t', '\n']) {
                return Err("reference contains a tab or newline".into());
            }
            println!("REF\t{}\t{kind}\t{name}", group.node);
        }
    }
    Ok(())
}

fn measure(file: &Path, warmup: usize, samples: usize) -> Result<(), Box<dyn std::error::Error>> {
    use std::io::{Seek, SeekFrom};

    let mut file = stde2e::fs::File::open(file)?;
    let mut byte = [0];
    for _ in 0..warmup {
        file.seek(SeekFrom::Start(0))?;
        TracedRead::read_exact(&mut file, &mut byte)?;
    }
    say_ready()?;
    let mut command = String::new();
    io::stdin().lock().read_line(&mut command)?;
    if command.trim() != "GO" {
        return Err("expected GO on stdin".into());
    }
    let mut times = Vec::with_capacity(samples);
    for _ in 0..samples {
        file.seek(SeekFrom::Start(0))?;
        let start = Instant::now();
        TracedRead::read_exact(&mut file, &mut byte)?;
        times.push(start.elapsed().as_nanos());
    }
    for time in times {
        println!("{time}");
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Args::parse().command {
        Command::Check => {
            let references = trace2e_client::o2m::get_references(Resource::new_file(
                "/trace2e-benchmark-preflight".to_string(),
            ))?;
            if references.len() != 1 {
                return Err("unexpected middleware node identity response".into());
            }
            println!("NODE\t{}", references[0].node);
            Ok(())
        }
        Command::Receive { address, sources, output } => receive(address, sources, &output),
        Command::Send { address, prefix, files } => send(address, &prefix, files),
        Command::Inspect { file } => inspect(&file),
        Command::Measure { file, warmup, samples } => measure(&file, warmup, samples),
        Command::Remove { file } => Ok(fs::remove_file(file)?),
    }
}
