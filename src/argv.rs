// START_AI_HEADER
// MODULE: src/argv.rs
// PURPOSE: What a program of this repository does with its command line before
//          anything else: a question about the program is answered, a word it
//          does not know is refused. Without this `--version` started a node on
//          the asker's data. Included by path into every program.
// DEPENDENCIES: MRGD_BUILD_SHA from build.rs
// END_AI_HEADER

use std::ffi::OsString;

// answered:start
//   purpose: Deal with the command line before a file or a port is opened.
//   input:  args - argv after the program name; subcommands - first words the
//           program reads itself; help - its one line of help
//   output: the code to exit with; None when the program is to run
//   sideEffects: writes the answer to stdout, the refusal to stderr
// answered:end
pub fn answered(args: &[OsString], subcommands: &[&str], help: &str) -> Option<i32> {
    let name = env!("CARGO_BIN_NAME");
    let first = args.first()?.to_string_lossy();
    if subcommands.contains(&first.as_ref()) {
        return None;
    }
    match first.as_ref() {
        "--version" if args.len() == 1 => println!(
            "{name} {} {}",
            env!("CARGO_PKG_VERSION"),
            env!("MRGD_BUILD_SHA")
        ),
        "--help" if args.len() == 1 => println!("{name}: {help}; --version, --help"),
        _ => {
            eprintln!("{name}: unexpected argument {first:?}; see --help");
            return Some(2);
        }
    }
    Some(0)
}
