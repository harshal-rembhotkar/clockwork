//! CLI tool for diffing dumped `clockwork` execution traces (milestone 7).
//!
//! Usage:
//!     cargo run --bin clockwork-trace -- diff <trace_a> <trace_b>

use std::env;
use std::path::Path;
use std::process;

use clockwork::trace::diff_trace_files;

#[allow(clippy::print_stdout)]
fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 4 || args[1] != "diff" {
        eprintln!("usage: clockwork-trace diff <trace_a> <trace_b>");
        process::exit(2);
    }
    let left = Path::new(&args[2]);
    let right = Path::new(&args[3]);
    match diff_trace_files(left, right) {
        Ok(None) => {
            println!("traces match identically");
        }
        Ok(Some(div)) => {
            println!("{div}");
            process::exit(1);
        }
        Err(err) => {
            eprintln!("clockwork-trace error: {err}");
            process::exit(2);
        }
    }
}
