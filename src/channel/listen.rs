//! Accepting TCP connections without trusting the address `accept(2)` reports.
//!
//! macOS can hand `accept` a connection that is already shut down, with a
//! peer address whose family is neither IPv4 nor IPv6. mio, under tokio's
//! `TcpListener::accept`, reports that only as a bare `InvalidInput`
//! ("invalid input parameter"), which names nothing.
//!
//! So on Unix the address is not asked of `accept` at all. It is read
//! afterwards with `getpeername`, and a failure there carries the OS's own
//! error. On Windows, `tokio::net::TcpListener` is wrapped directly.

use std::io;
use std::net::SocketAddr;

#[cfg(unix)]
mod imp {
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
        pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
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

    fn accept_raw(
        listener: &std::net::TcpListener,
    ) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
        let fd = accept_cloexec_nonblocking(listener.as_raw_fd())?;
        // SAFETY: `accept` just returned this descriptor, and nothing else owns it.
        let stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
        let peer = stream.peer_addr().map_err(|e| {
            io::Error::new(e.kind(), format!("accepted, but getpeername failed: {e}"))
        })?;
        Ok((tokio::net::TcpStream::from_std(stream)?, peer))
    }

    /// `accept4` with both flags set atomically. Setting CLOEXEC afterwards
    /// leaves a window in which an agent spawned on another thread inherits
    /// the socket — and an agent lives far longer than a connection.
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "dragonfly",
    ))]
    fn accept_cloexec_nonblocking(listener: libc::c_int) -> io::Result<libc::c_int> {
        // SAFETY: null address and length are allowed and ask for no address.
        let fd = unsafe {
            libc::accept4(
                listener,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            )
        };
        if fd < 0 {
            // WouldBlock passes through here and `try_io` reads it as not ready.
            return Err(io::Error::last_os_error());
        }
        Ok(fd)
    }

    /// macOS has no `accept4`, so the flags are set right after. The window
    /// is still there; std's own `accept` has the same one on this platform.
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "dragonfly",
    )))]
    fn accept_cloexec_nonblocking(listener: libc::c_int) -> io::Result<libc::c_int> {
        // SAFETY: null address and length are allowed and ask for no address.
        let fd = unsafe { libc::accept(listener, std::ptr::null_mut(), std::ptr::null_mut()) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let set = |get: libc::c_int, set: libc::c_int, flag: libc::c_int| {
            // SAFETY: plain fcntl on the descriptor `accept` just returned.
            let flags = unsafe { libc::fcntl(fd, get) };
            flags >= 0 && unsafe { libc::fcntl(fd, set, flags | flag) } >= 0
        };
        // BSDs inherit O_NONBLOCK from the listener and Linux does not;
        // setting it is right everywhere.
        if !set(libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC)
            || !set(libc::F_GETFL, libc::F_SETFL, libc::O_NONBLOCK)
        {
            let e = io::Error::last_os_error();
            // SAFETY: closing the descriptor nobody else has seen yet.
            unsafe { libc::close(fd) };
            return Err(e);
        }
        Ok(fd)
    }
}

#[cfg(not(unix))]
mod imp {
    use std::io;
    use std::net::SocketAddr;

    pub struct Listener(tokio::net::TcpListener);

    impl Listener {
        pub fn new(listener: tokio::net::TcpListener) -> io::Result<Self> {
            Ok(Self(listener))
        }

        #[cfg(test)]
        pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
            self.0.local_addr()
        }

        pub async fn accept(&self) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
            self.0.accept().await
        }
    }
}

pub struct Listener(imp::Listener);

impl Listener {
    pub fn new(listener: tokio::net::TcpListener) -> io::Result<Self> {
        Ok(Self(imp::Listener::new(listener)?))
    }

    #[cfg(test)]
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    pub async fn accept(&self) -> io::Result<(tokio::net::TcpStream, SocketAddr)> {
        self.0.accept().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test]
    async fn accepts_on_ipv4_and_on_a_dual_stack_wildcard() {
        let binds: &[&str] = if cfg!(windows) {
            // Windows `[::]` binds IPv6-only by default (IPV6_V6ONLY=1), so
            // connecting via 127.0.0.1 only reaches an IPv4 listener.
            &["127.0.0.1:0"]
        } else {
            &["127.0.0.1:0", "[::]:0"]
        };
        for bind in binds {
            let listener =
                Listener::new(tokio::net::TcpListener::bind(bind).await.unwrap()).unwrap();
            let port = listener.local_addr().unwrap().port();
            let client = tokio::spawn(async move {
                let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port))
                    .await
                    .unwrap();
                c.write_all(b"hi").await.unwrap();
                c
            });
            let (mut stream, peer) = listener.accept().await.unwrap();
            assert!(peer.ip().to_canonical().is_loopback(), "{bind}: {peer}");
            let mut buf = [0u8; 2];
            stream.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"hi");

            #[cfg(unix)]
            {
                use std::os::fd::AsRawFd as _;
                // CLOEXEC, so an agent spawned later does not inherit the socket.
                // SAFETY: plain fcntl on a descriptor the stream owns.
                let flags = unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_GETFD) };
                assert_ne!(flags & libc::FD_CLOEXEC, 0);
                // Non-blocking, which tokio assumes and does not check.
                // SAFETY: as above.
                let status = unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_GETFL) };
                assert_ne!(status & libc::O_NONBLOCK, 0);
            }
            drop(client.await.unwrap());
        }
    }
}
