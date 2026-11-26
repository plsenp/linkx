//! tokio driver:后台 runtime 持有 `Client`,通过 channel 与宿主交互。
//!
//! 三个 channel:
//!   - host_rx:宿主 `post(Request)`;
//!   - self_rx:reader 回灌的 `SocketData/SocketClosed`(以及建连后的 `Connected`);
//!   - reply_tx:交给宿主的 `Reply`。
//!
//! `Client` 只在 driver 线程里被 `ffi::execute` 推进,满足内核"单线程状态机"的前提。
//! 定时器(ScheduleTimer/CancelTimer)暂原样转交宿主,下一步接入。

use std::collections::HashMap;
use std::sync::mpsc as std_mp;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc as tokio_mp;

use linkx_core::client::{Client, ClientConfig};
use linkx_core::control::{Event, Reply, Request};
use linkx_core::ffi;

use crate::net::{self, Connection, NetworkConfig};
use crate::reader;
use crate::store::Store;

type Writer = tokio::io::WriteHalf<Connection>;

pub struct Driver {
    req_tx: tokio_mp::UnboundedSender<Request>,
    /// `std::sync::mpsc::Receiver` 不是 `Sync`;C ABI 要求同一个 handle 可被
    /// 多线程 poll,所以只把"取 reply"这一小段串行化。`post` 只用无锁的
    /// `UnboundedSender`,不会被等待 reply 的线程挡住。
    reply_rx: std::sync::Mutex<std_mp::Receiver<Reply>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Driver {
    pub fn spawn(
        host: String,
        port: u16,
        client_cfg: ClientConfig,
        net_cfg: NetworkConfig,
        store_path: Option<String>,
    ) -> Self {
        let (req_tx, req_rx) = tokio_mp::unbounded_channel::<Request>();
        let (reply_tx, reply_rx) = std_mp::channel::<Reply>();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("driver runtime");
            rt.block_on(run(
                host, port, client_cfg, net_cfg, store_path, req_rx, reply_tx,
            ));
        });
        Self {
            req_tx,
            reply_rx: std::sync::Mutex::new(reply_rx),
            thread: Some(thread),
        }
    }

    /// 投递一条宿主请求。driver 已退出(channel 关闭)时返回 false。
    pub fn post(&self, req: Request) -> bool {
        self.req_tx.send(req).is_ok()
    }

    /// 回前台:恢复心跳/死链计时;若在等待重连则立即重连。
    pub fn foreground(&self) {
        self.post(Request::Foreground);
    }

    /// 进后台:暂停心跳/死链/退避计时(避免后台期间退避被拉长)。
    pub fn background(&self) {
        self.post(Request::Background);
    }

    /// 切网:立即判定当前连接失效并重连,重置退避。
    pub fn network_changed(&self) {
        self.post(Request::NetworkChanged);
    }

    pub fn provide_token(&self, token: impl Into<String>) {
        self.post(Request::ProvideToken {
            token: token.into(),
        });
    }

    /// 取走眼下可用的 Reply(最多等 100ms 拿第一条)。
    pub fn poll(&self) -> Vec<Reply> {
        self.poll_timeout(Duration::from_millis(100))
    }

    /// 带超时地取 reply。`timeout=0` 表示只做一次非阻塞尝试。
    ///
    /// 同一时刻只允许一个线程从 channel 取;其余线程在 mutex 上等待,
    /// 因而不会出现两条线程各拿一半 reply 的情况。
    pub fn poll_timeout(&self, timeout: Duration) -> Vec<Reply> {
        let rx = self.reply_rx.lock().unwrap_or_else(|e| e.into_inner());
        let first = if timeout.is_zero() {
            rx.try_recv().ok()
        } else {
            rx.recv_timeout(timeout).ok()
        };
        let Some(first) = first else {
            return Vec::new();
        };
        let mut out = vec![first];
        while let Ok(r) = rx.try_recv() {
            out.push(r);
        }
        out
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        // 让 driver 线程从 select! 里退出并 join,否则每 free 一个 handle
        // 就泄漏一个 runtime 线程。Close 是控制协议里已有的请求。
        let _ = self.req_tx.send(Request::Close);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

async fn run(
    host: String,
    port: u16,
    client_cfg: ClientConfig,
    net_cfg: NetworkConfig,
    store_path: Option<String>,
    mut host_rx: tokio_mp::UnboundedReceiver<Request>,
    reply_tx: std_mp::Sender<Reply>,
) {
    // 本地库打开失败不阻止连接:消息仍然能收发,只是不能离线查历史。
    // 失败通过一条 Error 事件告诉宿主,由它决定提示还是重建库。
    let mut store = match store_path {
        Some(path) => match Store::open(std::path::Path::new(&path)) {
            Ok(s) => Some(s),
            Err(err) => {
                let _ = reply_tx.send(Reply::Event(Event::Error {
                    code: 0,
                    msg: format!("open local store {path}: {err}"),
                }));
                None
            }
        },
        None => None,
    };
    let mut client = Client::new(client_cfg);
    let mut writer: Option<Writer> = None;
    let mut read_task: Option<tokio::task::JoinHandle<()>> = None;
    // 定时器:Session 只产出 Schedule/Cancel,真正计时由 driver 里的 tokio task 负责;
    // 到点后以 TimerFired 回灌(带 generation,过期的会被 Session 丢弃)。
    let mut timers: HashMap<u32, tokio::task::JoinHandle<()>> = HashMap::new();
    let (self_tx, mut self_rx) = tokio_mp::unbounded_channel::<Request>();

    let init = ffi::outcome_to_replies(client.start());
    apply(
        init,
        &mut writer,
        &mut read_task,
        &mut timers,
        &mut store,
        &host,
        port,
        &net_cfg,
        &reply_tx,
        &self_tx,
    )
    .await;

    loop {
        let req = tokio::select! {
            Some(req) = host_rx.recv() => req,
            Some(req) = self_rx.recv() => req,
        };
        if matches!(req, Request::Close) {
            break;
        }
        // 本地库请求不经过内核:内核是纯状态机,查询是 I/O。
        if answer_local(&mut store, &req, &reply_tx) {
            continue;
        }
        let replies = ffi::execute(&mut client, req);
        apply(
            replies,
            &mut writer,
            &mut read_task,
            &mut timers,
            &mut store,
            &host,
            port,
            &net_cfg,
            &reply_tx,
            &self_tx,
        )
        .await;
    }

    if let Some(h) = read_task.take() {
        h.abort();
    }
    for (_, h) in timers.drain() {
        h.abort();
    }
}

/// 本地库请求的直接回答。返回 true 表示已处理,不要再交给内核。
fn answer_local(
    store: &mut Option<Store>,
    req: &Request,
    reply_tx: &std_mp::Sender<Reply>,
) -> bool {
    match req {
        Request::QueryMessages(q) => {
            let event = match store {
                Some(s) => match s.query(q) {
                    Ok(page) => Event::MessageQueryPage {
                        req_id: q.req_id,
                        records: page.records,
                        has_more: page.has_more,
                        next_before_seq: page.next_before_seq,
                        next_before_ts: page.next_before_ts,
                    },
                    Err(err) => Event::Error {
                        code: 0,
                        msg: format!("query messages: {err}"),
                    },
                },
                None => Event::Error {
                    code: 0,
                    msg: "local store is not enabled".into(),
                },
            };
            let _ = reply_tx.send(Reply::Event(event));
            true
        }
        Request::LocalStats { req_id } => {
            let event = match store {
                Some(s) => match s.stats() {
                    Ok(st) => Event::LocalStatsResult {
                        req_id: *req_id,
                        msg_count: st.msg_count,
                        conv_count: st.conv_count,
                        pending_count: st.pending_count,
                        db_bytes: st.db_bytes,
                    },
                    Err(err) => Event::Error {
                        code: 0,
                        msg: format!("local stats: {err}"),
                    },
                },
                None => Event::Error {
                    code: 0,
                    msg: "local store is not enabled".into(),
                },
            };
            let _ = reply_tx.send(Reply::Event(event));
            true
        }
        Request::ClearLocal(c) => {
            // 清理是唯一需要可变连接(写事务)的本地操作,所以这里拿 &mut。
            let event = match store.as_mut() {
                Some(s) => match s.clear(c) {
                    Ok(deleted) => Event::ClearedResult {
                        req_id: c.req_id,
                        deleted,
                    },
                    Err(err) => Event::Error {
                        code: 0,
                        msg: format!("clear local: {err}"),
                    },
                },
                None => Event::Error {
                    code: 0,
                    msg: "local store is not enabled".into(),
                },
            };
            let _ = reply_tx.send(Reply::Event(event));
            true
        }
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply(
    replies: Vec<Reply>,
    writer: &mut Option<Writer>,
    read_task: &mut Option<tokio::task::JoinHandle<()>>,
    timers: &mut HashMap<u32, tokio::task::JoinHandle<()>>,
    store: &mut Option<Store>,
    host: &str,
    port: u16,
    net_cfg: &NetworkConfig,
    reply_tx: &std_mp::Sender<Reply>,
    self_tx: &tokio_mp::UnboundedSender<Request>,
) {
    for reply in replies {
        match reply {
            Reply::Frame { bytes } => {
                if let Some(w) = writer.as_mut()
                    && w.write_all(&bytes).await.is_err()
                {
                    *writer = None;
                    if let Some(h) = read_task.take() {
                        h.abort();
                    }
                }
            }
            Reply::OpenSocket => {
                if let Some(h) = read_task.take() {
                    h.abort();
                }
                *writer = None;
                for (_, h) in timers.drain() {
                    h.abort();
                }
                // 建连/TLS/代理握手都要有上限:否则 host 黑洞时 free 会卡在
                // driver 的 join 里,宿主表现为"断开按钮没反应"。
                let opened =
                    tokio::time::timeout(Duration::from_secs(10), net::open(host, port, net_cfg))
                        .await;
                match opened {
                    Ok(Ok(conn)) => {
                        let (r, w) = tokio::io::split(conn);
                        *writer = Some(w);
                        *read_task = Some(reader::spawn_reader(r, self_tx.clone()));
                        // socket 已建立:通知内核进入 AUTH 流程。
                        let _ = self_tx.send(Request::Connected);
                    }
                    Ok(Err(err)) => {
                        let _ = reply_tx.send(Reply::Event(linkx_core::control::Event::Error {
                            code: 0,
                            msg: format!("connect: {err}"),
                        }));
                    }
                    Err(_) => {
                        let _ = reply_tx.send(Reply::Event(linkx_core::control::Event::Error {
                            code: 0,
                            msg: "connect: timeout after 10s".into(),
                        }));
                    }
                }
            }
            Reply::CloseSocket { .. } => {
                if let Some(h) = read_task.take() {
                    h.abort();
                }
                *writer = None;
                for (_, h) in timers.drain() {
                    h.abort();
                }
            }
            Reply::ScheduleTimer {
                id,
                generation,
                after_ms,
            } => {
                if let Some(h) = timers.remove(&id) {
                    h.abort();
                }
                let tx = self_tx.clone();
                let handle = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(after_ms)).await;
                    let _ = tx.send(Request::TimerFired { id, generation });
                });
                timers.insert(id, handle);
            }
            Reply::CancelTimer { id, .. } => {
                if let Some(h) = timers.remove(&id) {
                    h.abort();
                }
            }
            Reply::StoreCmd { id, cmd } => {
                // 有本地库就自己落盘(宿主无感);没有则保持旧行为转交宿主,
                // 让 Flutter/原生壳可以自己实现存储。
                match store.as_mut() {
                    Some(s) => {
                        let _ = s.apply(&cmd);
                    }
                    None => {
                        let _ = reply_tx.send(Reply::StoreCmd { id, cmd });
                    }
                }
            }
            other => {
                let _ = reply_tx.send(other);
            }
        }
    }
}

#[cfg(test)]
// 假网关是测试脚手架:if let 嵌套、loop/while let、Default 后逐字段赋值
// 都是为了让报文构造对应到线上帧的顺序,不值得为 lint 重塑。
#[allow(
    clippy::collapsible_if,
    clippy::while_let_loop,
    clippy::field_reassign_with_default
)]
mod tests {
    use super::*;
    use linkx_core::control::Event;
    use linkx_core::wire::{Codec, Frame};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn network_changed_reconnects_and_reaches_ready_again() {
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(lis.local_addr().unwrap()).unwrap();
                let codec = Codec::gateway();
                // 两次连接,各自完成一次 AUTH。
                for _ in 0..2 {
                    let (mut s, _) = lis.accept().await.unwrap();
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 512];
                    loop {
                        let n = s.read(&mut chunk).await.unwrap();
                        buf.extend_from_slice(&chunk[..n]);
                        if let Ok((f, _)) = codec.decode(&buf) {
                            assert_eq!(f.cmd, 1);
                            break;
                        }
                    }
                    let ack = vec![0x08, 42];
                    s.write_all(&codec.encode(&Frame::new(2, 0, ack)).unwrap())
                        .await
                        .unwrap();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
        });
        let addr = addr_rx.recv().unwrap();
        let driver = Driver::spawn(
            addr.ip().to_string(),
            addr.port(),
            ClientConfig::default(),
            NetworkConfig::default(),
            None,
        );
        let mut need_token = false;
        for _ in 0..30 {
            for r in driver.poll() {
                if matches!(r, Reply::NeedToken) {
                    need_token = true;
                }
            }
            if need_token {
                break;
            }
        }
        assert!(need_token);
        driver.provide_token("tok");
        let mut ready = false;
        for _ in 0..50 {
            for r in driver.poll() {
                if matches!(r, Reply::Event(Event::StateChanged { state: 4 })) {
                    ready = true;
                }
            }
            if ready {
                break;
            }
        }
        assert!(ready, "首次认证未到 Ready");

        driver.network_changed();
        let mut saw_disconnect = false;
        let mut back_to_ready = false;
        for _ in 0..80 {
            for r in driver.poll() {
                if let Reply::Event(Event::StateChanged { state }) = r {
                    if state == 1 {
                        saw_disconnect = true;
                    }
                    if state == 4 && saw_disconnect {
                        back_to_ready = true;
                    }
                }
            }
            if back_to_ready {
                break;
            }
        }
        assert!(saw_disconnect, "切网应触发 Disconnected");
        assert!(back_to_ready, "切网后应自动重连并重新 Ready");
    }

    /// 交付即落库:假网关回 AUTH_OK 后推一条消息,本地 SQLite 里应当有它。
    #[test]
    fn delivered_messages_are_persisted_to_local_store() {
        let dir = std::env::temp_dir().join(format!(
            "linkx-store-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let db = dir.join("linkx.db");

        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(lis.local_addr().unwrap()).unwrap();
                let codec = Codec::gateway();
                let (mut s, _) = lis.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 512];
                loop {
                    let n = s.read(&mut chunk).await.unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                    if let Ok((f, used)) = codec.decode(&buf) {
                        if f.cmd == 1 {
                            buf.drain(..used);
                            break;
                        }
                    }
                }
                // AUTH_OK(uid=42)
                s.write_all(&codec.encode(&Frame::new(2, 0, vec![0x08, 42])).unwrap())
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
                let push = linkx_core::proto::Push {
                    conv: "c1".into(),
                    seq: 1,
                    body: b"hi".to_vec(),
                    sender: "42".into(),
                    ts: 100,
                    kind: String::new(),
                };
                s.write_all(&codec.encode(&Frame::new(8, 0, push.encode())).unwrap())
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(400)).await;
            });
        });
        let addr = addr_rx.recv().unwrap();
        let driver = Driver::spawn(
            addr.ip().to_string(),
            addr.port(),
            ClientConfig::default(),
            NetworkConfig::default(),
            Some(db.to_string_lossy().to_string()),
        );

        let mut need_token = false;
        for _ in 0..50 {
            for r in driver.poll() {
                if matches!(r, Reply::NeedToken) {
                    need_token = true;
                }
            }
            if need_token {
                break;
            }
        }
        assert!(need_token);
        driver.provide_token("tok");
        driver.post(Request::Subscribe { conv: "c1".into() });

        let mut delivered = false;
        for _ in 0..100 {
            for r in driver.poll() {
                if let Reply::Event(Event::Deliver { seq, .. }) = r {
                    if seq == 1 {
                        delivered = true;
                    }
                }
            }
            if delivered {
                break;
            }
        }
        assert!(delivered, "没有收到 Deliver");

        // StoreCmd 在 Deliver 之前写入(apply 按 reply 顺序处理),
        // 所以此刻另开连接读库就能看到。
        let store = crate::store::Store::open(&db).unwrap();
        let page = store
            .query(&linkx_core::control::QueryMessagesReq {
                conv: "c1".into(),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(page.records.len(), 1, "消息应已落库");
        assert_eq!(page.records[0].seq, 1);
        assert_eq!(page.records[0].payload, b"hi");

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn spawn_gateway(
        heartbeat_ack: bool,
        pings_tx: std::sync::mpsc::Sender<u32>,
    ) -> (
        std::sync::mpsc::Receiver<std::net::SocketAddr>,
        std::thread::JoinHandle<()>,
    ) {
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(lis.local_addr().unwrap()).unwrap();
                let (mut s, _) = lis.accept().await.unwrap();
                let codec = Codec::gateway();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 512];
                // 等 AUTH。
                loop {
                    let n = s.read(&mut chunk).await.unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                    if let Ok((f, used)) = codec.decode(&buf) {
                        assert_eq!(f.cmd, 1);
                        buf.drain(..used);
                        break;
                    }
                }
                s.write_all(&codec.encode(&Frame::new(2, 0, vec![0x08, 42])).unwrap())
                    .await
                    .unwrap();
                // 处理 PING;不心跳应答时保持沉默,让死链定时器触发。
                let mut pings = 0u32;
                let deadline = tokio::time::Instant::now() + Duration::from_millis(900);
                while tokio::time::Instant::now() < deadline {
                    let n =
                        match tokio::time::timeout(Duration::from_millis(120), s.read(&mut chunk))
                            .await
                        {
                            Ok(Ok(n)) => n,
                            Ok(Err(_)) => break,
                            Err(_) => continue,
                        };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    loop {
                        match codec.decode(&buf) {
                            Ok((f, used)) => {
                                buf.drain(..used);
                                if f.cmd == 5 {
                                    pings += 1;
                                    if heartbeat_ack {
                                        s.write_all(
                                            &codec.encode(&Frame::new(6, 0, Vec::new())).unwrap(),
                                        )
                                        .await
                                        .unwrap();
                                    }
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
                let _ = pings_tx.send(pings);
            });
        });
        (addr_rx, handle)
    }

    #[tokio::test]
    async fn heartbeat_pings_and_keeps_link_alive() {
        let (pings_tx, pings_rx) = std::sync::mpsc::channel();
        let (addr_rx, server) = spawn_gateway(true, pings_tx);
        let addr = addr_rx.recv().unwrap();
        let mut session = linkx_core::session::SessionConfig::default();
        session.heartbeat_ms = 80;
        session.dead_ms = 2_000;
        let cfg = ClientConfig {
            session,
            ..ClientConfig::default()
        };
        let driver = Driver::spawn(
            addr.ip().to_string(),
            addr.port(),
            cfg,
            NetworkConfig::default(),
            None,
        );
        // 等 NeedToken -> 给 token。
        for _ in 0..30 {
            if driver.poll().iter().any(|r| matches!(r, Reply::NeedToken)) {
                break;
            }
        }
        driver.provide_token("tok");
        let pings = pings_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("server result");
        server.join().unwrap();
        assert!(pings >= 2, "心跳应至少发 2 次, got {pings}");
    }

    #[tokio::test]
    async fn silence_triggers_dead_link_reconnect() {
        let (pings_tx, _pings_rx) = std::sync::mpsc::channel();
        let (addr_rx, server) = spawn_gateway(false, pings_tx);
        let addr = addr_rx.recv().unwrap();
        let mut session = linkx_core::session::SessionConfig::default();
        session.heartbeat_ms = 80;
        session.dead_ms = 200;
        let cfg = ClientConfig {
            session,
            ..ClientConfig::default()
        };
        let driver = Driver::spawn(
            addr.ip().to_string(),
            addr.port(),
            cfg,
            NetworkConfig::default(),
            None,
        );
        for _ in 0..30 {
            if driver.poll().iter().any(|r| matches!(r, Reply::NeedToken)) {
                break;
            }
        }
        driver.provide_token("tok");
        let mut disconnected = false;
        for _ in 0..30 {
            for r in driver.poll() {
                if matches!(r, Reply::Event(Event::StateChanged { state: 1 })) {
                    disconnected = true;
                }
            }
            if disconnected {
                break;
            }
        }
        server.join().unwrap();
        assert!(disconnected, "无心跳应答时死链定时器应触发 Disconnected");
    }

    #[tokio::test]
    async fn auth_deadline_fires_and_closes() {
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(lis.local_addr().unwrap()).unwrap();
                let (sock, _) = lis.accept().await.unwrap();
                tokio::time::sleep(Duration::from_millis(800)).await;
                drop(sock);
            });
        });
        let addr = addr_rx.recv().unwrap();
        let mut session = linkx_core::session::SessionConfig::default();
        session.auth_timeout_ms = 100;
        let cfg = ClientConfig {
            session,
            ..ClientConfig::default()
        };
        let driver = Driver::spawn(
            addr.ip().to_string(),
            addr.port(),
            cfg,
            NetworkConfig::default(),
            None,
        );
        let mut closed = false;
        for _ in 0..30 {
            for r in driver.poll() {
                // CloseSocket 由 driver 内部消化(它是 Session 的动作,不是业务事件);
                // 宿主看到的是 StateChanged(Disconnected)=1,足以证明定时器触发了失败路径。
                if matches!(r, Reply::Event(Event::StateChanged { state: 1 })) {
                    closed = true;
                }
            }
            if closed {
                break;
            }
        }
        assert!(closed, "认证超时后 driver 应关闭连接并排重连");
    }

    #[tokio::test]
    async fn connects_authenticates_and_reaches_ready() {
        // 监听器必须在 server 自己的 runtime 里创建:tokio 对象绑定原始 runtime 的 I/O driver。
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(lis.local_addr().unwrap()).unwrap();
                let (mut s, _) = lis.accept().await.unwrap();
                let codec = Codec::gateway();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 512];
                loop {
                    let n = s.read(&mut chunk).await.unwrap();
                    buf.extend_from_slice(&chunk[..n]);
                    if let Ok((f, _)) = codec.decode(&buf) {
                        assert_eq!(f.cmd, 1, "AUTH");
                        break;
                    }
                }
                let ack = vec![0x08, 42]; // AuthOK{uid:42}
                let out = codec.encode(&Frame::new(2, 0, ack)).unwrap();
                s.write_all(&out).await.unwrap();
                tokio::time::sleep(Duration::from_millis(300)).await;
            });
        });

        let addr = addr_rx.recv().unwrap();
        let driver = Driver::spawn(
            addr.ip().to_string(),
            addr.port(),
            ClientConfig::default(),
            NetworkConfig::default(),
            None,
        );
        let mut need_token = false;
        for _ in 0..30 {
            for r in driver.poll() {
                eprintln!("[test] before-token: {r:?}");
                if matches!(r, Reply::NeedToken) {
                    need_token = true;
                }
            }
            if need_token {
                break;
            }
        }
        assert!(need_token, "driver 没把 NeedToken 交给宿主");
        driver.post(Request::ProvideToken {
            token: "tok".into(),
        });

        let mut ready = false;
        for _ in 0..50 {
            for r in driver.poll() {
                eprintln!("[test] after-token: {r:?}");
                if matches!(r, Reply::Event(Event::StateChanged { state }) if state == 4) {
                    ready = true;
                }
            }
            if ready {
                break;
            }
        }
        assert!(ready, "driver 未走完 连接→AUTH→Ready");
    }
}
