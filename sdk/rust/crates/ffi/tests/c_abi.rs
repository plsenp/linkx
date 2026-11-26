//! C ABI 冒烟测试:测试代码**不 import** `linkx_ffi::c_abi` 的 Rust 类型,
//! 而是像 Dart/`cgo` 一样声明 `extern "C"` 签名并直接调用导出符号。
//!
//! 覆盖:
//!   - handle 生命周期(new/free);
//!   - reply 所有权(next/wait 返回的 LinkxBuf 由 reply_free 释放,重复 free 安全);
//!   - 错误码与 thread-local last_error;
//!   - 多线程并发 post/next_reply(同一个 handle);
//!   - 最小业务闭环:NeedToken -> ProvideToken -> Ready -> Subscribe -> Send
//!     -> SEND_ACK + PUSH -> Deliver/Cursor。

use std::ffi::{CString, c_void};
use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
use std::os::raw::{c_char, c_int};
use std::ptr;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use linkx_core::control::{Event, Reply, Request};
use linkx_core::proto;
use linkx_core::wire::{Codec, Frame};

/// 与 include/linkx.h 的 LinkxBuf 逐字段一致。
#[repr(C)]
struct LinkxBuf {
    data: *mut u8,
    len: usize,
    cap: usize,
}

impl LinkxBuf {
    fn zeroed() -> Self {
        Self {
            data: ptr::null_mut(),
            len: 0,
            cap: 0,
        }
    }
}

unsafe extern "C" {
    fn linkx_abi_version() -> u32;
    fn linkx_version() -> *const c_char;
    fn linkx_last_error() -> *const c_char;
    fn linkx_client_new(host: *const c_char, port: u16, device: *const c_char) -> *mut c_void;
    fn linkx_client_new_with_config(config_json: *const c_char) -> *mut c_void;
    fn linkx_client_post(client: *const c_void, request: *const u8, request_len: usize) -> c_int;
    fn linkx_client_next_reply(client: *const c_void, out: *mut LinkxBuf) -> c_int;
    fn linkx_client_wait_reply(client: *const c_void, timeout_ms: u32, out: *mut LinkxBuf)
    -> c_int;
    fn linkx_reply_free(reply: *mut LinkxBuf);
    fn linkx_client_free(client: *mut c_void);
}

fn last_error() -> String {
    let p = unsafe { linkx_last_error() };
    if p.is_null() {
        return String::new();
    }
    unsafe { std::ffi::CStr::from_ptr(p) }
        .to_string_lossy()
        .into_owned()
}

fn take_reply(buf: &mut LinkxBuf) -> Vec<u8> {
    let bytes = unsafe { slice::from_raw_parts(buf.data, buf.len) }.to_vec();
    unsafe { linkx_reply_free(buf) };
    bytes
}

fn wait_for(
    client: *const c_void,
    pred: impl Fn(&[u8]) -> bool,
    timeout: Duration,
) -> Option<Vec<u8>> {
    let deadline = Instant::now() + timeout;
    loop {
        let mut buf = LinkxBuf::zeroed();
        match unsafe { linkx_client_wait_reply(client, 50, &mut buf) } {
            1 => {
                let bytes = take_reply(&mut buf);
                if pred(&bytes) {
                    return Some(bytes);
                }
            }
            0 => {}
            other => panic!("wait_reply failed: {other}: {}", last_error()),
        }
        if Instant::now() >= deadline {
            return None;
        }
    }
}

const CMD_AUTH: u16 = 1;
const CMD_AUTH_OK: u16 = 2;
const CMD_SEND: u16 = 3;
const CMD_SEND_ACK: u16 = 4;
const CMD_PING: u16 = 5;
const CMD_PONG: u16 = 6;
const CMD_PUSH: u16 = 8;

fn send_frame(sock: &mut std::net::TcpStream, codec: &Codec, frame: Frame) {
    let bytes = codec.encode(&frame).expect("encode frame");
    sock.write_all(&bytes).expect("write frame");
}

/// 最小假网关:一次连接,完成 AUTH,收到 SEND 后回 ACK 并(可选)推一条消息。
fn spawn_gateway(one_push: bool) -> (u16, thread::JoinHandle<()>) {
    let lis = TcpListener::bind("127.0.0.1:0").expect("bind fake gateway");
    let port = lis.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        let (mut sock, _) = lis.accept().expect("accept");
        sock.set_read_timeout(Some(Duration::from_millis(100)))
            .expect("read timeout");
        let codec = Codec::gateway();
        let mut inbuf = Vec::new();
        let mut saw_auth = false;
        let mut saw_send = false;
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            let mut chunk = [0u8; 4096];
            match sock.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => inbuf.extend_from_slice(&chunk[..n]),
                Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    continue;
                }
                Err(_) => break,
            }
            while let Ok((frame, used)) = codec.decode(&inbuf) {
                inbuf.drain(..used);
                match frame.cmd {
                    CMD_AUTH => {
                        saw_auth = true;
                        send_frame(
                            &mut sock,
                            &codec,
                            Frame::new(CMD_AUTH_OK, 0, proto::AuthOK { uid: 1001 }.encode()),
                        );
                    }
                    CMD_SEND => {
                        saw_send = true;
                        let req = proto::SendRequest::decode(&frame.payload).expect("send req");
                        assert_eq!(req.conv, "p:1001:1002");
                        assert_eq!(req.cmid, "m1");
                        assert!(!req.body.is_empty(), "content 不能为空");
                        let ack = proto::SendAck {
                            cmid: req.cmid,
                            seq: 7,
                            dup: false,
                        }
                        .encode();
                        send_frame(&mut sock, &codec, Frame::new(CMD_SEND_ACK, frame.seq, ack));
                        if one_push {
                            let push = proto::Push {
                                conv: "p:1001:1002".into(),
                                seq: 1,
                                body: req.body,
                                sender: "1001".into(),
                                ts: 1_700_000_000_000,
                                kind: String::new(),
                            }
                            .encode();
                            send_frame(&mut sock, &codec, Frame::new(CMD_PUSH, 0, push));
                        }
                    }
                    CMD_PING => {
                        send_frame(&mut sock, &codec, Frame::new(CMD_PONG, 0, Vec::new()));
                    }
                    _ => {}
                }
            }
            if one_push && saw_auth && saw_send {
                // 给客户端留出读 ACK/PUSH 的时间,然后主动关连接。
                thread::sleep(Duration::from_millis(300));
                break;
            }
        }
    });
    (port, handle)
}

/// 假网关:收到 SEND 后连续推 `pushes` 条消息,用于并发 poll 压测。
fn spawn_push_gateway(pushes: usize) -> (u16, thread::JoinHandle<()>) {
    let lis = TcpListener::bind("127.0.0.1:0").expect("bind fake gateway");
    let port = lis.local_addr().expect("addr").port();
    let handle = thread::spawn(move || {
        let (mut sock, _) = lis.accept().expect("accept");
        sock.set_read_timeout(Some(Duration::from_millis(100)))
            .expect("read timeout");
        let codec = Codec::gateway();
        let mut inbuf = Vec::new();
        let mut auth = false;
        let mut triggered = false;
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            let mut chunk = [0u8; 4096];
            match sock.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => inbuf.extend_from_slice(&chunk[..n]),
                Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    // 推送发完后继续读,直到客户端 free 导致 EOF。
                    if triggered {
                        thread::sleep(Duration::from_millis(50));
                    }
                    continue;
                }
                Err(_) => break,
            }
            while let Ok((frame, used)) = codec.decode(&inbuf) {
                inbuf.drain(..used);
                match frame.cmd {
                    CMD_AUTH => {
                        auth = true;
                        send_frame(
                            &mut sock,
                            &codec,
                            Frame::new(CMD_AUTH_OK, 0, proto::AuthOK { uid: 1001 }.encode()),
                        );
                    }
                    CMD_SEND if auth && !triggered => {
                        triggered = true;
                        let ack = proto::SendAck {
                            cmid: "go".into(),
                            seq: 0,
                            dup: false,
                        }
                        .encode();
                        send_frame(&mut sock, &codec, Frame::new(CMD_SEND_ACK, frame.seq, ack));
                        for n in 1..=pushes {
                            let push = proto::Push {
                                conv: "c1".into(),
                                seq: n as i64,
                                body: vec![0x0a, 0x01, b'x'],
                                sender: "1001".into(),
                                ts: n as i64,
                                kind: String::new(),
                            }
                            .encode();
                            send_frame(&mut sock, &codec, Frame::new(CMD_PUSH, 0, push));
                            thread::sleep(Duration::from_millis(2));
                        }
                    }
                    CMD_PING => {
                        send_frame(&mut sock, &codec, Frame::new(CMD_PONG, 0, Vec::new()));
                    }
                    _ => {}
                }
            }
        }
    });
    (port, handle)
}

#[test]
fn c_abi_smoke_end_to_end() {
    linkx_ffi::c_abi::force_link_for_tests();
    assert_eq!(unsafe { linkx_abi_version() }, 1);
    let version = unsafe { std::ffi::CStr::from_ptr(linkx_version()) }
        .to_str()
        .expect("version utf8");
    assert!(!version.is_empty());

    let (port, gateway) = spawn_gateway(true);
    let host = CString::new("127.0.0.1").unwrap();
    let device = CString::new("c-abi-smoke").unwrap();
    let client = unsafe { linkx_client_new(host.as_ptr(), port, device.as_ptr()) };
    assert!(!client.is_null(), "new failed: {}", last_error());

    // NeedToken 是第一个业务 reply(OpenSocket 被 native driver 内部消化)。
    let need = Reply::NeedToken.encode();
    assert!(
        wait_for(client, |b| b == need, Duration::from_secs(3)).is_some(),
        "没有收到 NeedToken: {}",
        last_error()
    );

    // 非法 Request 必须被拒绝,且不能把半解码状态喂给状态机。
    let bad = [0xffu8];
    assert_eq!(
        unsafe { linkx_client_post(client, bad.as_ptr(), bad.len()) },
        -2
    );
    assert!(
        last_error().contains("invalid Request"),
        "last_error={}",
        last_error()
    );

    let token = Request::ProvideToken {
        token: "tk-alice".into(),
    }
    .encode();
    assert_eq!(
        unsafe { linkx_client_post(client, token.as_ptr(), token.len()) },
        0
    );

    let ready = Reply::Event(Event::StateChanged { state: 4 }).encode();
    assert!(
        wait_for(client, |b| b == ready, Duration::from_secs(5)).is_some(),
        "没有到 Ready: {}",
        last_error()
    );

    let sub = Request::Subscribe {
        conv: "p:1001:1002".into(),
    }
    .encode();
    assert_eq!(
        unsafe { linkx_client_post(client, sub.as_ptr(), sub.len()) },
        0
    );

    // Content{text:{text:"hi"}} 的线格式。
    let content = vec![0x0a, 0x04, 0x0a, 0x02, b'h', b'i'];
    let send = Request::Send {
        conv: "p:1001:1002".into(),
        cmid: "m1".into(),
        content,
    }
    .encode();
    assert_eq!(
        unsafe { linkx_client_post(client, send.as_ptr(), send.len()) },
        0
    );

    let acked = Reply::Event(Event::SendAcked {
        cmid: "m1".into(),
        seq: 7,
        dup: false,
    })
    .encode();
    assert!(
        wait_for(client, |b| b == acked, Duration::from_secs(5)).is_some(),
        "没有收到 SendAcked: {}",
        last_error()
    );

    let delivered = Reply::Event(Event::Deliver {
        conv: "p:1001:1002".into(),
        seq: 1,
        ts: 1_700_000_000_000,
        sender: 1001,
        kind: String::new(),
        cmid: String::new(),
        payload: vec![0x0a, 0x04, 0x0a, 0x02, b'h', b'i'],
    })
    .encode();
    assert!(
        wait_for(client, |b| b == delivered, Duration::from_secs(5)).is_some(),
        "没有收到 Deliver: {}",
        last_error()
    );

    let cursor = Reply::Event(Event::Cursor {
        conv: "p:1001:1002".into(),
        last_seq: 1,
        max_seq: 1,
    })
    .encode();
    assert!(
        wait_for(client, |b| b == cursor, Duration::from_secs(5)).is_some(),
        "没有收到 Cursor: {}",
        last_error()
    );

    // 参数校验
    let mut out = LinkxBuf::zeroed();
    assert_eq!(
        unsafe { linkx_client_next_reply(ptr::null(), &mut out) },
        -1
    );
    assert_eq!(unsafe { linkx_client_post(client, ptr::null(), 0) }, -1);
    assert_eq!(
        unsafe { linkx_client_next_reply(client, ptr::null_mut()) },
        -1
    );

    // 重复 free:第一次释放真实 reply 后,第二次应是 no-op。
    let mut reply = LinkxBuf::zeroed();
    let rc = unsafe { linkx_client_wait_reply(client, 0, &mut reply) };
    assert!(rc == 0 || rc == 1, "unexpected rc={rc}");
    unsafe { linkx_reply_free(&mut reply) };
    assert!(reply.data.is_null() && reply.len == 0 && reply.cap == 0);
    unsafe { linkx_reply_free(&mut reply) };
    unsafe { linkx_reply_free(ptr::null_mut()) };

    unsafe { linkx_client_free(client) };
    gateway.join().expect("gateway join");

    // free(NULL) 与构造参数校验。
    unsafe { linkx_client_free(ptr::null_mut()) };
    assert!(unsafe { linkx_client_new(ptr::null(), 1, device.as_ptr()) }.is_null());
    assert!(!last_error().is_empty());
    assert!(unsafe { linkx_client_new(host.as_ptr(), 0, device.as_ptr()) }.is_null());
    let bad_cfg = CString::new(r#"{"host":"h","port":1,"tls":{"webpki_roots":false}}"#).unwrap();
    assert!(unsafe { linkx_client_new_with_config(bad_cfg.as_ptr()) }.is_null());
    let bad_json = CString::new("{").unwrap();
    assert!(unsafe { linkx_client_new_with_config(bad_json.as_ptr()) }.is_null());
}

#[test]
fn c_abi_handle_is_thread_safe() {
    linkx_ffi::c_abi::force_link_for_tests();
    const PUSHES: usize = 60;
    let (port, gateway) = spawn_push_gateway(PUSHES);
    let host = CString::new("127.0.0.1").unwrap();
    let device = CString::new("c-abi-threads").unwrap();
    let client = unsafe { linkx_client_new(host.as_ptr(), port, device.as_ptr()) };
    assert!(!client.is_null(), "new failed: {}", last_error());

    assert!(
        wait_for(
            client,
            |b| b == Reply::NeedToken.encode(),
            Duration::from_secs(3)
        )
        .is_some(),
        "no NeedToken"
    );
    let token = Request::ProvideToken { token: "tk".into() }.encode();
    assert_eq!(
        unsafe { linkx_client_post(client, token.as_ptr(), token.len()) },
        0
    );
    assert!(
        wait_for(
            client,
            |b| b == Reply::Event(Event::StateChanged { state: 4 }).encode(),
            Duration::from_secs(5)
        )
        .is_some(),
        "no Ready"
    );
    let sub = Request::Subscribe { conv: "c1".into() }.encode();
    assert_eq!(
        unsafe { linkx_client_post(client, sub.as_ptr(), sub.len()) },
        0
    );

    // 触发假网关的推送。
    let go = Request::Send {
        conv: "c1".into(),
        cmid: "go".into(),
        content: vec![0x0a, 0x01, b'x'],
    }
    .encode();
    assert_eq!(
        unsafe { linkx_client_post(client, go.as_ptr(), go.len()) },
        0
    );

    let received = Arc::new(AtomicUsize::new(0));
    let errors = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let received = Arc::clone(&received);
        let errors = Arc::clone(&errors);
        let addr = client as usize;
        handles.push(thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_millis(900);
            while Instant::now() < deadline {
                let mut buf = LinkxBuf::zeroed();
                let rc = unsafe { linkx_client_next_reply(addr as *const c_void, &mut buf) };
                match rc {
                    1 => {
                        assert!(buf.len > 0);
                        let _ = take_reply(&mut buf);
                        received.fetch_add(1, Ordering::Relaxed);
                    }
                    0 => thread::yield_now(),
                    other => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        panic!("next_reply failed: {other}: {}", last_error());
                    }
                }
            }
        }));
    }
    // 并发 post 也走同一个 handle;用生命周期请求,不改变连接状态。
    {
        let addr = client as usize;
        handles.push(thread::spawn(move || {
            let req = Request::Foreground.encode();
            for _ in 0..200 {
                let rc =
                    unsafe { linkx_client_post(addr as *const c_void, req.as_ptr(), req.len()) };
                assert_eq!(rc, 0, "post failed: {}", last_error());
            }
        }));
    }
    for h in handles {
        h.join().expect("worker");
    }
    assert_eq!(errors.load(Ordering::Relaxed), 0);
    assert!(
        received.load(Ordering::Relaxed) > 0,
        "并发 poll 没有取到任何 reply"
    );

    // handle 仍然可用:能正常 free(内部会 join driver 线程)。
    unsafe { linkx_client_free(client) };
    gateway.join().expect("gateway join");
}

#[test]
fn c_abi_connect_failure_is_reported_not_panicked() {
    linkx_ffi::c_abi::force_link_for_tests();
    // 绑定一个端口后立刻关闭,确保 connect 失败;错误应走 Reply::Event(Error),
    // 而不是 panic 或永久阻塞。
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let host = CString::new("127.0.0.1").unwrap();
    let device = CString::new("c-abi-connect-fail").unwrap();
    let client = unsafe { linkx_client_new(host.as_ptr(), port, device.as_ptr()) };
    assert!(!client.is_null());

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut saw_error = false;
    while Instant::now() < deadline {
        let mut buf = LinkxBuf::zeroed();
        let rc = unsafe { linkx_client_wait_reply(client, 100, &mut buf) };
        if rc == 1 {
            let bytes = take_reply(&mut buf);
            // 不依赖 Reply::decode:Event(Error) 的编码以 0x3a 开头(Reply field 7)。
            if bytes.first() == Some(&0x3a) {
                saw_error = true;
                break;
            }
        } else if rc < 0 {
            panic!("wait_reply failed: {rc}: {}", last_error());
        }
    }
    assert!(saw_error, "connect 失败应上报 Error 事件");
    unsafe { linkx_client_free(client) };
}
