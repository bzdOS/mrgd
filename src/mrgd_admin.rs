// START_AI_HEADER
// MODULE: src/mrgd_admin.rs
// PURPOSE: Server admin CLI. Verbs: `observer` — create a read-only observer account
//          on this node by appending to the data-dir's accounts.jsonl and minting its
//          access token into a file (mode 600), never printed; `double` — create a
//          WRITABLE account (no observer flag) and, with --join-of, join it into
//          every room the named user is a member of (journal appends only); `leave-dead`
//          — room curation: append a leave for one named user to the journals of rooms
//          whose entity is dead (same liveness rules as the bridge gate, keep-list
//          honoured) and print the left/remaining counters — rooms and history are
//          never deleted.
// DEPENDENCIES: mrgd lib (auth, hubd_bridge), serde_json, std
// PUBLIC_API: run() subcommand of matrix-hs (admin)
// END_AI_HEADER

//! ```sh
//! MATRIX_HS_TOKEN_SECRET=... mrgd-admin observer \
//!     --data-dir ./hs-data --user observer --server example.org \
//!     --token-file ./observer.token
//! ```
//!
//! The account is a normal user record with `observer: true`; it has no usable
//! password (an Argon2id hash of freshly random bytes nobody keeps), so the
//! token in the file is its only credential. The server picks the record up on
//! the next accounts replay (restart, or whenever the operator replays).
//!
//! Exit codes: 0 = created, 2 = bad invocation (missing secret, bad args).

use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

// AdminArgs:start
//   purpose: Parsed command line of the account-making admin verbs (observer,
//            double): the account's localpart and server, its device id, the
//            data dir, the token file and — for `double` only — the localpart
//            whose rooms the new account is joined into.
//   input:  built by parse_args
//   output: AdminArgs
//   sideEffects: none
// AdminArgs:end
struct AdminArgs {
    user: String,
    server: String,
    device: String,
    data_dir: PathBuf,
    token_file: PathBuf,
    join_of: Option<String>,
}

// parse_args:start
//   purpose: Parse `observer --data-dir D --user U --server S --token-file T
//            [--device X]` or `double --data-dir D --user U --server S
//            --token-file T [--device X] --join-of <localpart>`. Every value is
//            a separate argv word (no "=" forms this server's other tools do
//            not accept either). Defaults: user = the verb, device "OBS1"
//            (observer) / "DBL1" (double), data-dir from $MATRIX_HS_DATA_DIR.
//            --join-of is accepted for `double` only.
//   input:  argv[1..], verb
//   output: Some(AdminArgs) on success
//   sideEffects: none; on error prints usage to stderr and returns None
fn parse_args(args: &[String], verb: &str) -> Option<AdminArgs> {
    let mut it = args.iter();
    if it.next().map(|s| s.as_str()) != Some(verb) {
        match verb {
            "double" => eprintln!(
                "usage: mrgd-admin double --data-dir D --user U --server S --token-file T [--device X] --join-of <localpart>"
            ),
            _ => eprintln!(
                "usage: mrgd-admin observer --data-dir D --user U --server S --token-file T [--device X]"
            ),
        }
        return None;
    }
    let mut data_dir: Option<PathBuf> = std::env::var("MATRIX_HS_DATA_DIR")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let mut user = verb.to_string();
    let mut server: Option<String> = None;
    let mut device = if verb == "double" { "DBL1" } else { "OBS1" }.to_string();
    let mut token_file: Option<PathBuf> = None;
    let mut join_of: Option<String> = None;
    while let Some(flag) = it.next() {
        let value = match it.next() {
            Some(v) => v,
            None => {
                eprintln!("mrgd-admin: {flag} needs a value");
                return None;
            }
        };
        match flag.as_str() {
            "--data-dir" => data_dir = Some(PathBuf::from(value)),
            "--user" => user = value.clone(),
            "--server" => server = Some(value.clone()),
            "--device" => device = value.clone(),
            "--token-file" => token_file = Some(PathBuf::from(value)),
            "--join-of" if verb == "double" => join_of = Some(value.clone()),
            other => {
                eprintln!("mrgd-admin: unknown flag {other}");
                return None;
            }
        }
    }
    let server = match server.or_else(|| {
        std::env::var("MATRIX_HS_SERVER_NAME").ok().filter(|s| !s.is_empty())
    }) {
        Some(s) => s,
        None => {
            eprintln!("mrgd-admin: --server (or MATRIX_HS_SERVER_NAME) is required");
            return None;
        }
    };
    let (data_dir, token_file) = match (data_dir, token_file) {
        (Some(d), Some(t)) => (d, t),
        _ => {
            eprintln!("mrgd-admin: --data-dir and --token-file are both required");
            return None;
        }
    };
    if user.starts_with('@') || user.contains(':') || user.is_empty() {
        eprintln!("mrgd-admin: --user must be a bare localpart");
        return None;
    }
    if let Some(j) = &join_of {
        if j.starts_with('@') || j.contains(':') || j.is_empty() {
            eprintln!("mrgd-admin: --join-of must be a bare localpart");
            return None;
        }
    }
    Some(AdminArgs { user, server, device, data_dir, token_file, join_of })
}
// parse_args:end

// run:start
//   purpose: Admin verbs `observer` / `double` / `leave-dead` — usable directly or
//            after the `admin` prefix that the one-program binary prepends
//            (`matrix-hs admin …`).
//   input:  argv with the verb at [0], or `admin` at [0] and the verb at [1]
//   output: exit code (0 created, 2 bad invocation)
//   sideEffects: delegates to observer_main / double_main / leave-dead_main
// run:end
pub fn run() -> std::process::ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: &[String] = match args.first().map(|s| s.as_str()) {
        Some("admin") => &args[1..],
        _ => &args,
    };
    match args.first().map(|s| s.as_str()) {
        Some("observer") => observer_main(args),
        Some("double") => double_main(args),
        Some("leave-dead") => leave_dead_main(args),
        _ => {
            eprintln!(
                "usage: mrgd-admin observer --data-dir D --user U --server S --token-file T [--device X]\n       \
                 mrgd-admin double --data-dir D --user U --server S --token-file T [--device X] --join-of <localpart>\n       \
                 mrgd-admin leave-dead --data-dir D --user U --server S [--queues-dir Q] [--hub-dir H]"
            );
            std::process::ExitCode::from(2)
        }
    }
}

// observer_main:start
//   purpose: The `observer` verb — append a read-only observer record and mint its
//            token file (behavior unchanged; parse_args validates this verb).
//   input:  argv including the verb at [0]
//   output: exit code (0 created, 2 bad invocation)
//   sideEffects: appends accounts.jsonl; writes/chmods the token file
// observer_main:end
fn observer_main(args: &[String]) -> std::process::ExitCode {
    let AdminArgs { user, server, device, data_dir, token_file, .. } = match parse_args(args, "observer") {
        Some(v) => v,
        None => return std::process::ExitCode::from(2),
    };

    // The token is HMAC-signed with the same secret the server verifies with, so
    // a minted token is only ever valid on the node whose secret was supplied.
    // Refuse to invent an ephemeral one here: a token signed against a random
    // key would look created, and be dead on arrival.
    let secret = match std::env::var("MATRIX_HS_TOKEN_SECRET") {
        Ok(s) if !s.is_empty() => s.into_bytes(),
        _ => {
            eprintln!("mrgd-admin: MATRIX_HS_TOKEN_SECRET is not set; refusing to mint a token");
            return std::process::ExitCode::from(2);
        }
    };

    let user_id = format!("@{user}:{server}");
    let password_hash = mrgd::auth::unusable_password_hash();
    let epoch = match recorded_state(&data_dir, &user) {
        Ok(epoch) => epoch,
        Err(msg) => {
            eprintln!("{msg}");
            return std::process::ExitCode::from(2);
        }
    };
    let token = mrgd::auth::sign_token(&secret, &user_id, &device, epoch);

    let accounts_path = match append_account_record(
        &data_dir, &user, &password_hash, &device, true, &token, &token_file,
    ) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e}");
            return std::process::ExitCode::from(2);
        }
    };

    // Never the token, never the secret — the file path stands in for both.
    println!("observer account {user_id} device {device} appended to {}", accounts_path.display());
    println!("token written to {} (mode 600)", token_file.display());
    std::process::ExitCode::SUCCESS
}

// recorded_state:start
//   purpose: What account_state.jsonl says about a name: a deactivated one is
//            refused, and a token must be of the recorded revocation epoch.
//   input:  data_dir, localpart
//   output: Ok(epoch, 0 when nothing is recorded); Err for a deactivated name
//           or an unreadable journal
//   sideEffects: none
// recorded_state:end
fn recorded_state(data_dir: &Path, user: &str) -> Result<u32, String> {
    let journal = data_dir.join(mrgd::persist::ACCOUNT_STATE_JOURNAL);
    let recorded = match std::fs::read_to_string(&journal) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(format!("mrgd-admin: read {}: {e}", journal.display())),
    };
    let mut epoch = 0u64;
    for record in recorded
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|r| r["localpart"] == user)
    {
        if record["deactivated"] == true {
            return Err(format!("mrgd-admin: account {user} is deactivated"));
        }
        epoch = epoch.max(record["epoch"].as_u64().unwrap_or(0));
    }
    Ok(u32::try_from(epoch).unwrap_or(u32::MAX))
}

// append_account_record:start
//   purpose: The account-making half shared by `observer` and `double`: append one
//            record to <data-dir>/accounts.jsonl and mint `token` into `token_file`
//            (mode 600, never printed). `observer` is the only difference between
//            the read-only observer and the writable double: true writes the
//            "observer":true flag, false leaves it out (replay reads an absent
//            flag as a normal writable account). Accounts first, then the token:
//            a file we cannot write must not leave the accounts journal
//            half-extended. The record is one append — the journal is
//            last-write-wins by design (persist.rs replay_accounts).
//   input:  data_dir, user localpart, password_hash, device, observer flag,
//           token, token_file
//   output: Ok(accounts_path) on success; Err(message) already prefixed with
//           "mrgd-admin:" for stderr
//   sideEffects: creates data_dir; appends accounts.jsonl; truncates, writes and
//                chmods the token file to 0600
// append_account_record:end
fn append_account_record(
    data_dir: &Path,
    user: &str,
    password_hash: &str,
    device: &str,
    observer: bool,
    token: &str,
    token_file: &Path,
) -> Result<PathBuf, String> {
    if let Err(e) = std::fs::create_dir_all(data_dir) {
        return Err(format!("mrgd-admin: create {}: {e}", data_dir.display()));
    }
    recorded_state(data_dir, user)?;
    let accounts_path = data_dir.join("accounts.jsonl");
    match mrgd::persist::mend_tail(&accounts_path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("mrgd-admin: mend {}: {e}", accounts_path.display()));
        }
        _ => {}
    }
    let mut line = serde_json::json!({
        "localpart":     user,
        "password_hash": password_hash,
        "device_id":     device,
    });
    if observer {
        line["observer"] = serde_json::Value::Bool(true);
    }
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&accounts_path)
        .map_err(|e| format!("mrgd-admin: open {}: {e}", accounts_path.display()))?;
    writeln!(f, "{line}")
        .map_err(|e| format!("mrgd-admin: append {}: {e}", accounts_path.display()))?;
    drop(f);

    // 600 always, even if the path already existed with a looser mode.
    let mut tf = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(token_file)
        .map_err(|e| format!("mrgd-admin: open {}: {e}", token_file.display()))?;
    writeln!(tf, "{token}")
        .map_err(|e| format!("mrgd-admin: write {}: {e}", token_file.display()))?;
    tf.flush()
        .map_err(|e| format!("mrgd-admin: flush {}: {e}", token_file.display()))?;
    std::fs::set_permissions(token_file, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| format!("mrgd-admin: chmod 600 {}: {e}", token_file.display()))?;
    drop(tf);
    Ok(accounts_path)
}

// double_main:start
//   purpose: The `double` verb — create a WRITABLE account (a record with no
//            observer flag) for a duplicate of the owner's login path, and with
//            --join-of <localpart> join it into every room that user is a member
//            of (journal appends only, see hubd_bridge::join_rooms_of_user; the
//            server applies them on its next replay, same contract as observer).
//            The password is an Argon2id hash of fresh random bytes nobody
//            keeps, so the token in the 0600 file is the only credential and it
//            is never printed.
//   input:  argv including the verb at [0]
//   output: exit code (0 created, 2 bad invocation or an unwritable room
//           journal); stdout has the account line, the token-file line and the
//           joined/skipped counters with their room ids
//   sideEffects: appends accounts.jsonl; writes/chmods the token file; one
//                m.room.member join line per joined room under <data-dir>/rooms/
// double_main:end
fn double_main(args: &[String]) -> std::process::ExitCode {
    let AdminArgs { user, server, device, data_dir, token_file, join_of } =
        match parse_args(args, "double") {
            Some(v) => v,
            None => return std::process::ExitCode::from(2),
        };
    let Some(join_of) = join_of else {
        eprintln!("mrgd-admin: double needs --join-of <localpart>");
        return std::process::ExitCode::from(2);
    };
    let secret = match std::env::var("MATRIX_HS_TOKEN_SECRET") {
        Ok(s) if !s.is_empty() => s.into_bytes(),
        _ => {
            eprintln!("mrgd-admin: MATRIX_HS_TOKEN_SECRET is not set; refusing to mint a token");
            return std::process::ExitCode::from(2);
        }
    };

    let user_id = format!("@{user}:{server}");
    let join_of_id = format!("@{join_of}:{server}");
    let password_hash = mrgd::auth::unusable_password_hash();
    let epoch = match recorded_state(&data_dir, &user) {
        Ok(epoch) => epoch,
        Err(msg) => {
            eprintln!("{msg}");
            return std::process::ExitCode::from(2);
        }
    };
    let token = mrgd::auth::sign_token(&secret, &user_id, &device, epoch);

    let accounts_path = match append_account_record(
        &data_dir, &user, &password_hash, &device, false, &token, &token_file,
    ) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e}");
            return std::process::ExitCode::from(2);
        }
    };
    println!("double account {user_id} device {device} appended to {}", accounts_path.display());
    println!("token written to {} (mode 600)", token_file.display());

    match mrgd::hubd_bridge::join_rooms_of_user(&data_dir, &user_id, &join_of_id) {
        Ok(counts) => {
            println!("joined={} skipped={}", counts.joined, counts.skipped);
            for room_id in &counts.joined_rooms {
                println!("joined {room_id}");
            }
            for room_id in &counts.skipped_rooms {
                println!("skipped {room_id}");
            }
            std::process::ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("mrgd-admin: double join {}: {e}", data_dir.display());
            std::process::ExitCode::from(2)
        }
    }
}

// parse_leave_args:start
//   purpose: Parse `leave-dead --data-dir D --user U --server S [--queues-dir Q]
//            [--hub-dir H]`. data-dir falls back to $MATRIX_HS_DATA_DIR, server to
//            $MATRIX_HS_SERVER_NAME, the liveness roots to their MATRIX_HS_HUBD_*
//            env counterparts — the same config the bridge reads. At least one root
//            is required: without it dead cannot be told from alive, and the prune
//            must fail closed rather than leave on a guess.
//   input:  argv including the verb at [0]
//   output: Some((mxid, data_dir, queues_dir, hub_dir)) / None with usage on stderr
//   sideEffects: none (prints errors only)
// parse_leave_args:end
fn parse_leave_args(
    args: &[String],
) -> Option<(String, PathBuf, Option<PathBuf>, Option<PathBuf>)> {
    if args.first().map(|s| s.as_str()) != Some("leave-dead") {
        eprintln!("usage: mrgd-admin leave-dead --data-dir D --user U --server S [--queues-dir Q] [--hub-dir H]");
        return None;
    }
    let env_path = |k: &str| {
        std::env::var(k).ok().filter(|s| !s.trim().is_empty()).map(PathBuf::from)
    };
    let mut data_dir = env_path("MATRIX_HS_DATA_DIR");
    let mut user: Option<String> = None;
    let mut server: Option<String> = None;
    let mut queues_dir = env_path("MATRIX_HS_HUBD_QUEUES_DIR");
    let mut hub_dir = env_path("MATRIX_HS_HUBD_HUB_DIR");
    let mut it = args[1..].iter();
    while let Some(flag) = it.next() {
        let value = match it.next() {
            Some(v) => v,
            None => {
                eprintln!("mrgd-admin: {flag} needs a value");
                return None;
            }
        };
        match flag.as_str() {
            "--data-dir" => data_dir = Some(PathBuf::from(value)),
            "--user" => user = Some(value.clone()),
            "--server" => server = Some(value.clone()),
            "--queues-dir" => queues_dir = Some(PathBuf::from(value)),
            "--hub-dir" => hub_dir = Some(PathBuf::from(value)),
            other => {
                eprintln!("mrgd-admin: unknown flag {other}");
                return None;
            }
        }
    }
    let server = server.or_else(|| {
        std::env::var("MATRIX_HS_SERVER_NAME").ok().filter(|s| !s.is_empty())
    });
    let (user, server, data_dir) = match (user, server, data_dir) {
        (Some(u), Some(s), Some(d)) => (u, s, d),
        _ => {
            eprintln!("mrgd-admin: leave-dead needs --user, --server (or MATRIX_HS_SERVER_NAME) and --data-dir (or MATRIX_HS_DATA_DIR)");
            return None;
        }
    };
    if user.starts_with('@') || user.contains(':') || user.is_empty() {
        eprintln!("mrgd-admin: --user must be a bare localpart");
        return None;
    }
    if queues_dir.is_none() && hub_dir.is_none() {
        eprintln!("mrgd-admin: leave-dead needs --queues-dir (MATRIX_HS_HUBD_QUEUES_DIR) and/or --hub-dir (MATRIX_HS_HUBD_HUB_DIR) — without a liveness root the tool cannot tell dead from alive and refuses to leave anyone");
        return None;
    }
    Some((format!("@{user}:{server}"), data_dir, queues_dir, hub_dir))
}

// leave_dead_main:start
//   purpose: The `leave-dead` verb (room curation): leave the named user out of the
//            rooms of dead entities and print the counters. Rooms and their history
//            are never deleted or rewritten; the appended leave takes effect on the
//            server's next replay (restart) — same contract as the observer record.
//   input:  argv including the verb at [0]
//   output: 0 with "left=N remaining=M" on stdout; 2 on bad invocation or an
//           unwritable room journal (exact error on stderr)
//   sideEffects: appends one m.room.member leave line per pruned room under
//                <data-dir>/rooms/
// leave_dead_main:end
fn leave_dead_main(args: &[String]) -> std::process::ExitCode {
    let Some((user_id, data_dir, queues_dir, hub_dir)) = parse_leave_args(args) else {
        return std::process::ExitCode::from(2);
    };
    let keep = mrgd::hubd_bridge::keep_from_lookup(&|k| std::env::var(k).ok());
    match mrgd::hubd_bridge::prune_dead_rooms(
        &data_dir,
        queues_dir.as_deref(),
        hub_dir.as_deref(),
        &user_id,
        &keep,
    ) {
        Ok(counts) => {
            println!("left={} remaining={}", counts.left, counts.remaining);
            std::process::ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("mrgd-admin: leave-dead {}: {e}", data_dir.display());
            std::process::ExitCode::from(2)
        }
    }
}
