// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/direct.rs
// PURPOSE: The carrier kind "direct" of the hub exchange: plain TCP between the
//          device and one ip:port the node was told to listen on, and the limits
//          that stand between that port and the node.
// INTENT: The only kind that may name an address other hosts reach, so it is
//         never a default: the node listens only with `--kind direct`, on a
//         specific address (no wildcard, no name, no port 0). It is not a zenoh
//         link: a zenoh listener takes any stranger in as a peer before anything
//         of ours is asked, and does not say which address a query came from, so
//         nothing could be limited by address. The kind is known to the hub
//         exchange alone, not to the node's carrier table (carriers::map_carriers).
//          Wire: u32 length, then the message; from the node a first byte says
//         whether it is a part of the exchange or the words of a refusal. One
//         connection is one exchange, sealed as on any carrier.
//          A connection not yet admitted costs the node one thread and a buffer
//         no larger than one record, lives HANDSHAKE at the longest, and is one of
//         PER_ADDRESS for its address (an IPv6 /64 counts as one). When WAITING of
//         them are open the oldest gives way. One address opens BURST connections
//         at once and RATE a second afterwards.
// DEPENDENCIES: std::net
// PUBLIC_API: KIND, address, Listener, Peer, connect, send, receive (crate only)
// END_AI_HEADER

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use mrgd_core::sync::Mutex;
use std::sync::{Arc, MutexGuard};
use std::time::{Duration, Instant};

pub(crate) const KIND: &str = "direct";
/// From the connection to the end of its first request record.
const HANDSHAKE: Duration = Duration::from_secs(10);
/// Silence after which an admitted device's connection is dropped.
const IDLE: Duration = Duration::from_secs(60);
const PER_ADDRESS: usize = 4;
const WAITING: usize = 256;
const BURST: f64 = 30.0;
const RATE: f64 = 2.0;
const REMEMBERED: usize = 4096;
const PART: u8 = 0;
const REFUSAL: u8 = 1;

// address:start
//   purpose: Read the ip:port of a direct carrier.
//   input:  text
//   output: the address, or why it is not one a node may listen on
//   sideEffects: none
// address:end
pub(crate) fn address(text: &str) -> Result<SocketAddr, String> {
    let address: SocketAddr = text
        .trim()
        .parse()
        .map_err(|_| format!("direct address {text:?} must be ip:port, not a name"))?;
    let ip = address.ip().to_canonical();
    let broadcast = matches!(ip, IpAddr::V4(v4) if v4.is_broadcast());
    if ip.is_unspecified() || ip.is_multicast() || broadcast {
        return Err(format!(
            "direct address {text:?} must be one specific address of this node"
        ));
    }
    if address.port() == 0 {
        return Err(format!("direct address {text:?} must name a port"));
    }
    Ok(address)
}

// What the limits count an address as.
fn counted(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(v6) => IpAddr::V6((u128::from(v6) & (!0u128 << 64)).into()),
        v4 => v4,
    }
}

struct Slot<S> {
    address: IpAddr,
    since: Instant,
    admitted: bool,
    stream: S,
}

struct Table<S> {
    open: HashMap<u64, Slot<S>>,
    /// Connections an address may still open, as of the instant.
    allowance: HashMap<IpAddr, (f64, Instant)>,
    next: u64,
}

impl<S> Table<S> {
    fn new() -> Self {
        Self {
            open: HashMap::new(),
            allowance: HashMap::new(),
            next: 0,
        }
    }

    // take:start
    //   purpose: Decide whether one more connection is taken.
    //   input:  its address, the time, its stream
    //   output: (its number if taken, the connection that gives way to it)
    //   sideEffects: counts the connection against its address
    // take:end
    fn take(&mut self, ip: IpAddr, now: Instant, stream: S) -> (Option<u64>, Option<S>) {
        let address = counted(ip);
        let refill = |left: f64, at: Instant| {
            (left + now.saturating_duration_since(at).as_secs_f64() * RATE).min(BURST)
        };
        if self.allowance.len() >= REMEMBERED {
            self.allowance
                .retain(|_, (left, at)| refill(*left, *at) < BURST);
            // More addresses than are remembered: they are new again.
            if self.allowance.len() >= REMEMBERED {
                self.allowance.clear();
            }
        }
        let allowance = self.allowance.entry(address).or_insert((BURST, now));
        *allowance = (refill(allowance.0, allowance.1), now);
        if allowance.0 < 1.0 {
            return (None, None);
        }
        allowance.0 -= 1.0;
        if self.open.values().filter(|s| s.address == address).count() >= PER_ADDRESS {
            return (None, None);
        }
        let waiting = self.open.iter().filter(|(_, s)| !s.admitted);
        let oldest = if waiting.clone().count() >= WAITING {
            waiting.min_by_key(|(id, s)| (s.since, **id)).map(|(id, _)| *id)
        } else {
            None
        };
        let gone = oldest.and_then(|id| self.open.remove(&id)).map(|s| s.stream);
        self.next += 1;
        let slot = Slot {
            address,
            since: now,
            admitted: false,
            stream,
        };
        self.open.insert(self.next, slot);
        (Some(self.next), gone)
    }
}

type Shared = Arc<Mutex<Table<TcpStream>>>;

fn locked(table: &Shared) -> MutexGuard<'_, Table<TcpStream>> {
    table.lock().unwrap_or_else(|e| e.into_inner())
}

// Count one more connection in, closing the one that gives way to it.
fn let_in(table: &Shared, ip: IpAddr, stream: TcpStream) -> Option<u64> {
    let (id, gone) = locked(table).take(ip, Instant::now(), stream);
    if let Some(gone) = gone {
        let _ = gone.shutdown(Shutdown::Both);
    }
    id
}

// Read exactly `buffer`: all of it by `deadline`, or with no deadline as long as
// the other end is never silent for IDLE.
fn fill(
    stream: &mut TcpStream,
    buffer: &mut [u8],
    deadline: Option<Instant>,
) -> std::io::Result<()> {
    let mut done = 0;
    while done < buffer.len() {
        let wait = match deadline {
            Some(at) => at.saturating_duration_since(Instant::now()),
            None => IDLE,
        };
        if wait.is_zero() {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        stream.set_read_timeout(Some(wait))?;
        match stream.read(&mut buffer[done..]) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => done += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The node's end of one connection.
pub(crate) struct Peer {
    stream: TcpStream,
    table: Shared,
    id: u64,
    deadline: Option<Instant>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        locked(&self.table).open.remove(&self.id);
    }
}

impl Peer {
    /// The length the next message claims, if it is at most `most`.
    pub(crate) fn expect(&mut self, most: usize) -> std::io::Result<usize> {
        let mut length = [0u8; 4];
        fill(&mut self.stream, &mut length, self.deadline)?;
        let length = u32::from_be_bytes(length) as usize;
        if length > most {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(length)
    }

    /// The next `length` bytes of the message, held only as they arrive.
    pub(crate) fn take(&mut self, length: usize, into: &mut Vec<u8>) -> std::io::Result<()> {
        let mut part = [0u8; 16 * 1024];
        let mut left = length;
        while left > 0 {
            let n = left.min(part.len());
            fill(&mut self.stream, &mut part[..n], self.deadline)?;
            into.extend_from_slice(&part[..n]);
            left -= n;
        }
        Ok(())
    }

    /// Read past `length` bytes of the message.
    pub(crate) fn discard(&mut self, length: usize) -> std::io::Result<()> {
        let mut part = [0u8; 16 * 1024];
        let mut left = length;
        while left > 0 {
            let n = left.min(part.len());
            fill(&mut self.stream, &mut part[..n], self.deadline)?;
            left -= n;
        }
        Ok(())
    }

    /// The device has proved it is served: the deadline and the waiting place go.
    pub(crate) fn admitted(&mut self) {
        self.deadline = None;
        if let Some(slot) = locked(&self.table).open.get_mut(&self.id) {
            slot.admitted = true;
        }
    }

    pub(crate) fn part(&mut self, part: &[u8]) -> std::io::Result<()> {
        self.write(PART, part)
    }

    pub(crate) fn refuse(&mut self, why: &str) -> std::io::Result<()> {
        self.write(REFUSAL, why.as_bytes())
    }

    fn write(&mut self, kind: u8, message: &[u8]) -> std::io::Result<()> {
        let mut head = [0u8; 5];
        head[..4].copy_from_slice(&(message.len() as u32 + 1).to_be_bytes());
        head[4] = kind;
        self.stream.write_all(&head)?;
        self.stream.write_all(message)
    }
}

/// A listening direct carrier; dropping it closes the port and its connections.
pub(crate) struct Listener {
    address: SocketAddr,
    table: Shared,
    stop: Arc<AtomicBool>,
    accepting: Option<std::thread::JoinHandle<()>>,
}

impl Listener {
    // open:start
    //   purpose: Listen on exactly this address and hand each connection the
    //            limits let in to `serve`, on a thread of its own.
    //   input:  ip:port, what to do with a connection
    //   output: the listener
    //   sideEffects: opens the port
    // open:end
    pub(crate) fn open(
        text: &str,
        serve: impl Fn(Peer) + Send + Sync + 'static,
    ) -> Result<Self, String> {
        let address = address(text)?;
        let listener =
            TcpListener::bind(address).map_err(|e| format!("direct: listen {address}: {e}"))?;
        let table: Shared = Arc::new(Mutex::new(Table::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let serve = Arc::new(serve);
        let (shared, stopping) = (table.clone(), stop.clone());
        let accepting = std::thread::spawn(move || loop {
            let accepted = listener.accept();
            if stopping.load(Ordering::SeqCst) {
                return;
            }
            let Ok((stream, from)) = accepted else {
                // Out of descriptors or the like: not a reason to spin.
                std::thread::sleep(Duration::from_millis(100));
                continue;
            };
            let Ok(held) = stream.try_clone() else {
                continue;
            };
            let Some(id) = let_in(&shared, from.ip(), held) else {
                continue;
            };
            let _ = stream.set_write_timeout(Some(IDLE));
            let _ = stream.set_nodelay(true);
            let peer = Peer {
                stream,
                table: shared.clone(),
                id,
                deadline: Some(Instant::now() + HANDSHAKE),
            };
            let serve = serve.clone();
            // A thread that cannot start drops the peer, which frees its place.
            let _ = std::thread::Builder::new().spawn(move || serve(peer));
        });
        Ok(Self {
            address,
            table,
            stop,
            accepting: Some(accepting),
        })
    }
}

#[cfg(test)]
impl Listener {
    /// What connections from `count` other addresses that never go further do to
    /// the table.
    pub(crate) fn crowd(&self, count: u32) {
        let near = TcpListener::bind("127.0.0.1:0").unwrap();
        let idle = TcpStream::connect(near.local_addr().unwrap()).unwrap();
        for n in 0..count {
            let ip = IpAddr::from(std::net::Ipv4Addr::from(0x0a00_0000 + n));
            let_in(&self.table, ip, idle.try_clone().unwrap());
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wake the accept.
        let woken = TcpStream::connect_timeout(&self.address, Duration::from_secs(2)).is_ok();
        if let Some(accepting) = self.accepting.take() {
            if woken {
                let _ = accepting.join();
            }
        }
        for slot in locked(&self.table).open.values() {
            let _ = slot.stream.shutdown(Shutdown::Both);
        }
    }
}

/// The device's side: open the connection of one exchange.
pub(crate) fn connect(text: &str, wait: Duration) -> Result<TcpStream, String> {
    let address = address(text)?;
    let failed = |e: std::io::Error| format!("direct: {address}: {e}");
    let stream = TcpStream::connect_timeout(&address, Duration::from_secs(15)).map_err(failed)?;
    stream.set_read_timeout(Some(wait)).map_err(failed)?;
    stream.set_write_timeout(Some(wait)).map_err(failed)?;
    Ok(stream)
}

pub(crate) fn send(stream: &mut TcpStream, message: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(message.len() as u32).to_be_bytes())?;
    stream.write_all(message)
}

// receive:start
//   purpose: The device's side: the node's next message.
//   input:  connection, the longest message expected
//   output: Ok(part), Err(the node's words of refusal), or None once the
//           connection gives nothing more
//   sideEffects: reads the connection
// receive:end
pub(crate) fn receive(stream: &mut TcpStream, most: usize) -> Option<Result<Vec<u8>, String>> {
    let mut length = [0u8; 4];
    stream.read_exact(&mut length).ok()?;
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 || length > most {
        return None;
    }
    let mut kind = [0u8; 1];
    stream.read_exact(&mut kind).ok()?;
    let mut message = vec![0u8; length - 1];
    stream.read_exact(&mut message).ok()?;
    Some(match kind[0] {
        PART => Ok(message),
        _ => Err(String::from_utf8_lossy(&message).into_owned()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_specific_address_is_listened_on() {
        for good in ["127.0.0.1:7500", "192.0.2.7:443", "[2001:db8::1]:7500"] {
            assert!(address(good).is_ok(), "{good}");
        }
        for bad in [
            "0.0.0.0:7500",
            "[::]:7500",
            "[::ffff:0.0.0.0]:7500",
            "255.255.255.255:7500",
            "239.1.1.1:7500",
            "localhost:7500",
            "192.0.2.7",
            "192.0.2.7:0",
        ] {
            assert!(address(bad).is_err(), "{bad}");
            assert!(Listener::open(bad, drop).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_address_has_few_places_and_the_oldest_waiting_gives_way() {
        let mut table = Table::new();
        let start = Instant::now();
        let ip = |n: u8| IpAddr::from([192, 0, 2, n]);
        for n in 0..PER_ADDRESS {
            assert!(table.take(ip(1), start, n).0.is_some());
        }
        assert!(table.take(ip(1), start, 0).0.is_none(), "a fifth place");
        // Another address is served all the same; an IPv6 /64 is one address.
        assert!(table.take(ip(2), start, 100).0.is_some());
        let six = |last: u16| IpAddr::from([0x2001, 0xdb8, 0, 0, 0, 0, 0, last]);
        for n in 0..PER_ADDRESS {
            assert!(table.take(six(n as u16), start, 200 + n).0.is_some());
        }
        assert!(table.take(six(99), start, 0).0.is_none());

        let mut table = Table::new();
        for n in 0..WAITING {
            let at = start + Duration::from_millis(n as u64);
            assert_eq!(table.take(ip(n as u8), at, n).1, None);
        }
        table.open.get_mut(&1).unwrap().admitted = true;
        // Full of waiting ones only after one more; the admitted one stays.
        assert_eq!(table.take(ip(200), start, 1000).1, None);
        assert_eq!(table.take(ip(201), start, 1001).1, Some(1000));
    }

    #[test]
    fn an_address_opens_a_burst_and_then_a_few_a_second() {
        let mut table = Table::new();
        let start = Instant::now();
        let ip = IpAddr::from([192, 0, 2, 1]);
        let mut taken = 0;
        for _ in 0..1000 {
            if let Some(id) = table.take(ip, start, ()).0 {
                table.open.remove(&id);
                taken += 1;
            }
        }
        assert_eq!(taken, BURST as usize);
        let later = start + Duration::from_secs(1);
        let mut more = 0;
        for _ in 0..1000 {
            if let Some(id) = table.take(ip, later, ()).0 {
                table.open.remove(&id);
                more += 1;
            }
        }
        assert_eq!(more, RATE as usize);
    }
}
