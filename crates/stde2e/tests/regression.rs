use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use stde2e::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
};

/// Regression test for read-before-receive.
///
/// The server side starts a blocking read before the client writes.
/// That blocked network read must NOT hold provenance reservations
/// that prevent the same process from performing the write.
///
/// With the old TracE2E ordering:
///
///     IoRequest(Input)
///     -> lock stream(R), process(W)
///     -> TCP read blocks
///
/// the subsequent write needs process(R) and cannot proceed.
///
/// With the buffered/new ordering:
///
///     TCP read blocks
///     -> no TracE2E provenance locks held
///     -> write can proceed
///     -> read receives bytes
///     -> provenance transition is performed
#[test]
#[ignore] // requires TracE2E middleware
fn stde2e_tcp_read_before_receive_does_not_block_write() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;

    let (read_started_tx, read_started_rx) = mpsc::channel();

    let server = thread::spawn(move || -> std::io::Result<()> {
        let (mut stream, _) = listener.accept()?;

        // Prevent the test from hanging forever if the old locking
        // behaviour is still present.
        stream.set_read_timeout(Some(Duration::from_secs(2)))?;

        let mut buf = [0u8; 4];

        // Tell the writer that we are about to start the read.
        read_started_tx.send(()).unwrap();

        // Under the old implementation this performs IoRequest first
        // and then blocks in the TCP read while holding reservations.
        stream.read(&mut buf)?;

        assert_eq!(&buf, b"test");

        Ok(())
    });

    let mut client = TcpStream::connect(addr)?;

    // Wait until the receiving thread is about to enter read().
    read_started_rx.recv().unwrap();

    // Give it enough time to actually become blocked in read().
    thread::sleep(Duration::from_millis(100));

    let start = Instant::now();

    // This write must still be able to proceed even though another
    // thread in the same process is blocked waiting for TCP input.
    client.write_all(b"test")?;

    let write_time = start.elapsed();

    assert!(
        write_time < Duration::from_secs(1),
        "write was blocked for {:?}; the blocked TCP read may still be \
         holding TracE2E provenance reservations",
        write_time
    );

    server.join().unwrap()?;

    Ok(())
}