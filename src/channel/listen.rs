//! Accepting TCP connections without trusting the address `accept(2)` reports.
//!
//! On a macOS machine with a corporate network agent (seen under Netskope),
//! `accept` returns a working connection with a peer address whose family is
//! neither IPv4 nor IPv6. mio, under tokio's `TcpListener::accept`, turns that
//! into a bare `InvalidInput` ("invalid input parameter") and closes the
//! connection it had just accepted, so every phone got a reset after its TLS
//! hello and nothing in omatether ever saw the connection.
//!
//! So the address is not asked of `accept` at all. It is read afterwards
//! with `getpeername`, which answers from the connection itself. The
//! allowlists need a real address, so a connection that cannot name its peer
//! is still refused, but its error now says which call failed.

use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd as _, FromRawFd as _};

use tokio::io::unix::AsyncFd;

pub struct Listener(AsyncFd<std::net::TcpListener>);

impl Listener {
    pub fn new(listener: tokio::net::TcpListener) -> io::Result<Self> {
        // `into_std` leaves it non-blocking, which `AsyncFd` needs.
        let listener = listener.into_std()?;
        // SAFETY: the listener owns its descriptor, and it is neither closed
        // nor replaced while the `AsyncFd` holds it.
        Ok(Self(unsafe { AsyncFd::register(listener) }?))
    }

    #[cfg(test)]
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.get_ref().local_addr()
    }

    pub async fn accept(&self) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
        loop {
            let mut ready = self.0.readable().await?;
            match ready.try_io(|listener| accept_raw(listener.get_ref())) {
                Ok(result) => return result,
                // Readiness was stale; `try_io` has cleared it.
                Err(_would_block) => continue,
            }
        }
    }
}

fn accept_raw(listener: &std::net::TcpListener) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
    // SAFETY: null address and length are allowed and ask for no address.
    let fd = unsafe {
        libc::accept(
            listener.as_raw_fd(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    if fd < 0 {
        // WouldBlock passes through here and `try_io` reads it as not ready.
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `accept` just returned this descriptor, and nothing else owns it.
    let stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    set_cloexec(fd)?;
    // BSDs inherit O_NONBLOCK from the listener and Linux does not; setting
    // it is right on both.
    stream.set_nonblocking(true)?;
    let peer = stream.peer_addr().map_err(|e| {
        io::Error::new(e.kind(), format!("accepted, but getpeername failed: {e}"))
    })?;
    Ok((tokio::net::TcpStream::from_std(stream)?, peer))
}

fn set_cloexec(fd: libc::c_int) -> io::Result<()> {
    // SAFETY: plain fcntl on a descriptor this function's caller owns.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test]
    async fn accepts_on_ipv4_and_on_a_dual_stack_wildcard() {
        for bind in ["127.0.0.1:0", "[::]:0"] {
            let listener = Listener::new(tokio::net::TcpListener::bind(bind).await.unwrap()).unwrap();
            let port = listener.local_addr().unwrap().port();
            let client = tokio::spawn(async move {
                let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                c.write_all(b"hi").await.unwrap();
                c
            });
            let (mut stream, peer) = listener.accept().await.unwrap();
            assert!(peer.ip().to_canonical().is_loopback(), "{bind}: {peer}");
            let mut buf = [0u8; 2];
            stream.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"hi");

            // CLOEXEC, so an agent spawned later does not inherit the socket.
            let flags = unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_GETFD) };
            assert_ne!(flags & libc::FD_CLOEXEC, 0);
            drop(client.await.unwrap());
        }
    }
}
