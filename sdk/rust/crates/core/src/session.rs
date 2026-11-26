//! L2 会话状态机:连接生命周期、认证、心跳、重连退避、顶号、前后台。
//!
//! 与 L3 一样是 Sans-I/O:不建 socket、不读时钟。适配层把底层事件(连上/断开/
//! 定时器到点/收到帧)喂进来,把 [`Cmd`] 执行掉(开/关 socket、写 AUTH/PING 帧、
//! 排定时器、向宿主要 token)。
//!
//! 定时器用 **generation** 区分:每次安排/取消都带一个自增号,适配层到点回传
//! 该号;过期定时器(已经被取消或重排)直接丢弃。这样"重排定时器"不需要
//! 适配层做额外的取消逻辑,也不会出现旧定时器把新连接踢掉。

/// 心跳间隔:30s 发一次 PING。
pub const DEFAULT_HEARTBEAT_MS: u64 = 30_000;
/// 90s 没有任何入站数据判定死链(心跳应答也算活动)。
pub const DEFAULT_DEAD_MS: u64 = 90_000;
/// 连上后等待 AUTH_OK 的上限。
pub const DEFAULT_AUTH_TIMEOUT_MS: u64 = 10_000;
/// 重连退避:首次 1s,指数翻倍,上限 30s。
pub const DEFAULT_RECONNECT_MIN_MS: u64 = 1_000;
pub const DEFAULT_RECONNECT_MAX_MS: u64 = 30_000;

/// 会话状态。`Kicked` / `Fatal` 是终态:不再重连,后续事件全部忽略。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Disconnected,
    Connecting,
    Authenticating,
    Ready,
    Kicked,
    Fatal,
}

/// 定时器种类。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerId {
    Heartbeat,
    AuthDeadline,
    DeadTimeout,
    Reconnect,
}

/// 会话配置。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionConfig {
    pub heartbeat_ms: u64,
    pub dead_ms: u64,
    pub auth_timeout_ms: u64,
    pub reconnect_min_ms: u64,
    pub reconnect_max_ms: u64,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            heartbeat_ms: DEFAULT_HEARTBEAT_MS,
            dead_ms: DEFAULT_DEAD_MS,
            auth_timeout_ms: DEFAULT_AUTH_TIMEOUT_MS,
            reconnect_min_ms: DEFAULT_RECONNECT_MIN_MS,
            reconnect_max_ms: DEFAULT_RECONNECT_MAX_MS,
        }
    }
}

/// 适配层要执行的动作。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cmd {
    /// 建立连接(地址/代理/TLS 由适配层按配置决定)。
    OpenSocket,
    /// 关闭当前连接;适配层必须幂等(可能早已断开)。
    CloseSocket {
        reason: CloseReason,
    },
    /// 写一帧 AUTH。
    Authenticate {
        token: String,
    },
    /// 写一帧 PING。
    SendPing,
    /// 向宿主要 token(下一次 AUTH 用)。适配层可通过 `provide_token` 回填。
    NeedToken,
    ScheduleTimer {
        id: TimerId,
        generation: u64,
        after_ms: u64,
    },
    CancelTimer {
        id: TimerId,
        generation: u64,
    },
    StateChanged(State),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    /// 建链/认证/心跳失败后由会话主动断开,准备重连。
    Reconnect,
    /// 顶号:服务端要求关闭,客户端不得立即重连。
    Kicked,
    /// 本地前后台/切网导致的主动断开。
    Lifecycle,
}

/// 连接会话状态机。一个账号一个实例。
#[derive(Debug)]
pub struct Session {
    cfg: SessionConfig,
    state: State,
    uid: Option<i64>,
    token: Option<String>,
    attempt: u32,
    paused: bool,
    gen_counter: u64,
    heartbeat_gen: Option<u64>,
    auth_gen: Option<u64>,
    dead_gen: Option<u64>,
    reconnect_gen: Option<u64>,
}

impl Session {
    pub fn new(cfg: SessionConfig) -> Self {
        Self {
            cfg,
            state: State::Disconnected,
            uid: None,
            token: None,
            attempt: 0,
            paused: false,
            gen_counter: 0,
            heartbeat_gen: None,
            auth_gen: None,
            dead_gen: None,
            reconnect_gen: None,
        }
    }

    pub fn state(&self) -> State {
        self.state
    }

    pub fn uid(&self) -> Option<i64> {
        self.uid
    }

    /// 终态:调用方应停止一切重连与 token 刷新。
    pub fn is_terminal(&self) -> bool {
        matches!(self.state, State::Kicked | State::Fatal)
    }

    /// 启动:发起首次连接。
    pub fn start(&mut self) -> Vec<Cmd> {
        if self.is_terminal() || self.state != State::Disconnected {
            return Vec::new();
        }
        self.state = State::Connecting;
        vec![Cmd::OpenSocket, Cmd::StateChanged(self.state)]
    }

    /// 底层连接建立成功。
    pub fn on_connected(&mut self) -> Vec<Cmd> {
        if self.state != State::Connecting || self.is_terminal() {
            return Vec::new();
        }
        self.state = State::Authenticating;
        let mut cmds = vec![Cmd::StateChanged(self.state)];
        cmds.extend(self.schedule(
            TimerSlot::Auth,
            TimerId::AuthDeadline,
            self.cfg.auth_timeout_ms,
        ));
        match &self.token {
            Some(token) => cmds.push(Cmd::Authenticate {
                token: token.clone(),
            }),
            None => cmds.push(Cmd::NeedToken),
        }
        cmds
    }

    /// 宿主提供(或刷新)token。正在认证时立即发出 AUTH。
    pub fn provide_token(&mut self, token: String) -> Vec<Cmd> {
        self.token = Some(token.clone());
        if self.state != State::Authenticating {
            return Vec::new();
        }
        let mut cmds = vec![Cmd::Authenticate { token }];
        cmds.extend(self.schedule(
            TimerSlot::Auth,
            TimerId::AuthDeadline,
            self.cfg.auth_timeout_ms,
        ));
        cmds
    }

    /// 认证成功:进入 Ready,开始心跳与死链检测。
    pub fn on_auth_ok(&mut self, uid: i64) -> Vec<Cmd> {
        if self.state != State::Authenticating {
            return Vec::new();
        }
        self.state = State::Ready;
        self.uid = Some(uid);
        self.attempt = 0;
        let mut cmds = vec![Cmd::StateChanged(self.state)];
        cmds.extend(self.cancel(TimerSlot::Auth, TimerId::AuthDeadline));
        cmds.extend(self.schedule(
            TimerSlot::Heartbeat,
            TimerId::Heartbeat,
            self.cfg.heartbeat_ms,
        ));
        cmds.extend(self.schedule(TimerSlot::Dead, TimerId::DeadTimeout, self.cfg.dead_ms));
        cmds
    }

    /// 认证失败。保留连接,让适配层刷新 token 后再 AUTH(网关不会因此关连接)。
    pub fn on_auth_failed(&mut self) -> Vec<Cmd> {
        if self.state != State::Authenticating {
            return Vec::new();
        }
        vec![Cmd::NeedToken]
    }

    /// 任何入站数据:重置死链定时器。
    pub fn on_activity(&mut self) -> Vec<Cmd> {
        if self.state != State::Ready {
            return Vec::new();
        }
        self.schedule(TimerSlot::Dead, TimerId::DeadTimeout, self.cfg.dead_ms)
    }

    /// 定时器到点。generation 不匹配(已取消/已重排)直接忽略。
    pub fn on_timer(&mut self, id: TimerId, generation: u64) -> Vec<Cmd> {
        if self.is_terminal() {
            return Vec::new();
        }
        let slot = match id {
            TimerId::Heartbeat => TimerSlot::Heartbeat,
            TimerId::AuthDeadline => TimerSlot::Auth,
            TimerId::DeadTimeout => TimerSlot::Dead,
            TimerId::Reconnect => TimerSlot::Reconnect,
        };
        if !self.take_timer(slot, id, generation) {
            return Vec::new();
        }
        match id {
            TimerId::Heartbeat => {
                if self.state != State::Ready {
                    return Vec::new();
                }
                let mut cmds = vec![Cmd::SendPing];
                cmds.extend(self.schedule(
                    TimerSlot::Heartbeat,
                    TimerId::Heartbeat,
                    self.cfg.heartbeat_ms,
                ));
                cmds
            }
            TimerId::DeadTimeout => {
                if self.state == State::Ready {
                    self.fail(CloseReason::Reconnect)
                } else {
                    Vec::new()
                }
            }
            TimerId::AuthDeadline => {
                if self.state == State::Authenticating {
                    self.fail(CloseReason::Reconnect)
                } else {
                    Vec::new()
                }
            }
            TimerId::Reconnect => {
                if self.state == State::Disconnected && !self.paused {
                    self.state = State::Connecting;
                    return vec![Cmd::OpenSocket, Cmd::StateChanged(self.state)];
                }
                Vec::new()
            }
        }
    }

    /// 底层连接断开(网络错误/对端关闭)。
    pub fn on_socket_closed(&mut self) -> Vec<Cmd> {
        if self.is_terminal() {
            return Vec::new();
        }
        if self.state == State::Disconnected {
            // 重连定时器已经排上,不要重复排。
            return Vec::new();
        }
        self.fail(CloseReason::Reconnect)
    }

    /// 收到 KICK:终态,禁止重连(否则两端互踢)。
    pub fn on_kick(&mut self) -> Vec<Cmd> {
        if self.is_terminal() {
            return Vec::new();
        }
        self.state = State::Kicked;
        let mut cmds = self.cancel_all();
        cmds.push(Cmd::CloseSocket {
            reason: CloseReason::Kicked,
        });
        cmds.push(Cmd::StateChanged(self.state));
        cmds
    }

    /// 服务端声明协议版本不支持:终态,重试没有意义。
    pub fn on_unsupported_proto(&mut self) -> Vec<Cmd> {
        if self.is_terminal() {
            return Vec::new();
        }
        self.state = State::Fatal;
        let mut cmds = self.cancel_all();
        cmds.push(Cmd::CloseSocket {
            reason: CloseReason::Kicked,
        });
        cmds.push(Cmd::StateChanged(self.state));
        cmds
    }

    /// 切网/网络变化:立即断开重连,重置退避(新网络可能完全可用)。
    pub fn on_network_changed(&mut self) -> Vec<Cmd> {
        if self.is_terminal() {
            return Vec::new();
        }
        self.attempt = 0;
        self.paused = false;
        let mut cmds = Vec::new();
        if self.state != State::Disconnected {
            cmds.push(Cmd::CloseSocket {
                reason: CloseReason::Lifecycle,
            });
            cmds.extend(self.cancel_all());
            self.state = State::Disconnected;
            cmds.push(Cmd::StateChanged(self.state));
        }
        cmds.extend(self.schedule(TimerSlot::Reconnect, TimerId::Reconnect, 0));
        cmds
    }

    /// 进后台:暂停心跳/死链/退避计时(否则回来时退避已经算到很远)。
    pub fn on_background(&mut self) -> Vec<Cmd> {
        if self.paused || self.is_terminal() {
            return Vec::new();
        }
        self.paused = true;
        let mut cmds = self.cancel(TimerSlot::Heartbeat, TimerId::Heartbeat);
        cmds.extend(self.cancel(TimerSlot::Dead, TimerId::DeadTimeout));
        cmds.extend(self.cancel(TimerSlot::Reconnect, TimerId::Reconnect));
        cmds
    }

    /// 回前台:若 Ready 则恢复心跳/死链;若在等待重连则立即重连。
    pub fn on_foreground(&mut self) -> Vec<Cmd> {
        if self.is_terminal() {
            return Vec::new();
        }
        let was_paused = self.paused;
        self.paused = false;
        let mut cmds = Vec::new();
        if was_paused && self.state == State::Ready {
            cmds.extend(self.schedule(
                TimerSlot::Heartbeat,
                TimerId::Heartbeat,
                self.cfg.heartbeat_ms,
            ));
            cmds.extend(self.schedule(TimerSlot::Dead, TimerId::DeadTimeout, self.cfg.dead_ms));
        } else if self.state == State::Disconnected {
            cmds.extend(self.schedule(TimerSlot::Reconnect, TimerId::Reconnect, 0));
        }
        cmds
    }

    /// 进入失败路径:关连接、按指数退避排重连。
    fn fail(&mut self, reason: CloseReason) -> Vec<Cmd> {
        self.state = State::Disconnected;
        self.attempt = self.attempt.saturating_add(1);
        let mut cmds = vec![Cmd::CloseSocket { reason }, Cmd::StateChanged(self.state)];
        cmds.extend(self.cancel(TimerSlot::Heartbeat, TimerId::Heartbeat));
        cmds.extend(self.cancel(TimerSlot::Dead, TimerId::DeadTimeout));
        cmds.extend(self.cancel(TimerSlot::Auth, TimerId::AuthDeadline));
        let delay = self.backoff_ms();
        if !self.paused {
            cmds.extend(self.schedule(TimerSlot::Reconnect, TimerId::Reconnect, delay));
        }
        cmds
    }

    fn backoff_ms(&self) -> u64 {
        let shift = self.attempt.saturating_sub(1).min(6);
        self.cfg
            .reconnect_min_ms
            .saturating_mul(1u64 << shift)
            .min(self.cfg.reconnect_max_ms)
    }

    fn next_gen(&mut self) -> u64 {
        self.gen_counter = self.gen_counter.wrapping_add(1);
        self.gen_counter
    }

    fn slot_mut(&mut self, slot: TimerSlot) -> &mut Option<u64> {
        match slot {
            TimerSlot::Heartbeat => &mut self.heartbeat_gen,
            TimerSlot::Auth => &mut self.auth_gen,
            TimerSlot::Dead => &mut self.dead_gen,
            TimerSlot::Reconnect => &mut self.reconnect_gen,
        }
    }

    fn schedule(&mut self, slot: TimerSlot, id: TimerId, after_ms: u64) -> Vec<Cmd> {
        let mut cmds = Vec::new();
        let generation = self.next_gen();
        if let Some(old) = self.slot_mut(slot).replace(generation) {
            cmds.push(Cmd::CancelTimer {
                id,
                generation: old,
            });
        }
        cmds.push(Cmd::ScheduleTimer {
            id,
            generation,
            after_ms,
        });
        cmds
    }

    fn cancel(&mut self, slot: TimerSlot, id: TimerId) -> Vec<Cmd> {
        match self.slot_mut(slot).take() {
            Some(generation) => vec![Cmd::CancelTimer { id, generation }],
            None => Vec::new(),
        }
    }

    fn take_timer(&mut self, slot: TimerSlot, id: TimerId, generation: u64) -> bool {
        let matches = matches!(self.slot_mut(slot), Some(current) if *current == generation);
        if matches {
            *self.slot_mut(slot) = None;
        }
        let _ = id;
        matches
    }

    fn cancel_all(&mut self) -> Vec<Cmd> {
        let mut cmds = self.cancel(TimerSlot::Heartbeat, TimerId::Heartbeat);
        cmds.extend(self.cancel(TimerSlot::Auth, TimerId::AuthDeadline));
        cmds.extend(self.cancel(TimerSlot::Dead, TimerId::DeadTimeout));
        cmds.extend(self.cancel(TimerSlot::Reconnect, TimerId::Reconnect));
        cmds
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimerSlot {
    Heartbeat,
    Auth,
    Dead,
    Reconnect,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> SessionConfig {
        SessionConfig {
            heartbeat_ms: 1_000,
            dead_ms: 3_000,
            auth_timeout_ms: 500,
            reconnect_min_ms: 100,
            reconnect_max_ms: 800,
        }
    }

    fn session() -> Session {
        Session::new(cfg())
    }

    /// 取最后一个某类定时器的 Schedule(并断言确实排了)。
    fn scheduled(cmds: &[Cmd], id: TimerId) -> (u64, u64) {
        cmds.iter()
            .rev()
            .find_map(|c| match c {
                Cmd::ScheduleTimer {
                    id: got,
                    generation,
                    after_ms,
                } if *got == id => Some((*generation, *after_ms)),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no ScheduleTimer({id:?}) in {cmds:?}"))
    }

    fn has(cmds: &[Cmd], pred: impl Fn(&Cmd) -> bool) -> bool {
        cmds.iter().any(pred)
    }

    #[test]
    fn start_opens_socket_once() {
        let mut s = session();
        let cmds = s.start();
        assert!(has(&cmds, |c| matches!(c, Cmd::OpenSocket)));
        assert_eq!(s.state(), State::Connecting);
        assert!(s.start().is_empty(), "重复 start 不应再开连接");
    }

    #[test]
    fn connected_without_token_asks_for_token() {
        let mut s = session();
        s.start();
        let cmds = s.on_connected();
        assert_eq!(s.state(), State::Authenticating);
        assert!(has(&cmds, |c| matches!(c, Cmd::NeedToken)));
        let (_, after) = scheduled(&cmds, TimerId::AuthDeadline);
        assert_eq!(after, 500);
    }

    #[test]
    fn token_flow_to_ready() {
        let mut s = session();
        s.start();
        s.on_connected();
        let cmds = s.provide_token("tok".into());
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::Authenticate { token } if token == "tok"
        )));
        let cmds = s.on_auth_ok(42);
        assert_eq!(s.state(), State::Ready);
        assert_eq!(s.uid(), Some(42));
        let (_, hb) = scheduled(&cmds, TimerId::Heartbeat);
        assert_eq!(hb, 1_000);
        let (_, dead) = scheduled(&cmds, TimerId::DeadTimeout);
        assert_eq!(dead, 3_000);
        // 认证成功后不该再有 auth deadline。
        assert!(!has(&cmds, |c| matches!(
            c,
            Cmd::ScheduleTimer {
                id: TimerId::AuthDeadline,
                ..
            }
        )));
    }

    #[test]
    fn token_supplied_before_connect_is_used_immediately() {
        let mut s = session();
        s.start();
        s.provide_token("tok".into());
        let cmds = s.on_connected();
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::Authenticate { token } if token == "tok"
        )));
        assert!(!has(&cmds, |c| matches!(c, Cmd::NeedToken)));
    }

    #[test]
    fn heartbeat_tick_pings_and_reschedules() {
        let mut s = session();
        s.start();
        s.on_connected();
        s.provide_token("tok".into());
        let cmds = s.on_auth_ok(42);
        let (g, _) = scheduled(&cmds, TimerId::Heartbeat);
        let cmds = s.on_timer(TimerId::Heartbeat, g);
        assert!(has(&cmds, |c| matches!(c, Cmd::SendPing)));
        let (next_gen, after) = scheduled(&cmds, TimerId::Heartbeat);
        assert_eq!(after, 1_000);
        assert_ne!(next_gen, g);
    }

    #[test]
    fn activity_resets_dead_timer_and_stale_timer_is_ignored() {
        let mut s = session();
        s.start();
        s.on_connected();
        s.provide_token("tok".into());
        let cmds = s.on_auth_ok(42);
        let (old_dead, _) = scheduled(&cmds, TimerId::DeadTimeout);

        let cmds = s.on_activity();
        let (new_dead, _) = scheduled(&cmds, TimerId::DeadTimeout);
        assert_ne!(old_dead, new_dead);
        // 旧定时器到点:generation 已失效,不得断连接。
        assert!(s.on_timer(TimerId::DeadTimeout, old_dead).is_empty());
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn dead_timeout_triggers_reconnect_with_backoff() {
        let mut s = session();
        s.start();
        s.on_connected();
        s.provide_token("tok".into());
        let cmds = s.on_auth_ok(42);
        let (dead, _) = scheduled(&cmds, TimerId::DeadTimeout);
        let cmds = s.on_timer(TimerId::DeadTimeout, dead);
        assert_eq!(s.state(), State::Disconnected);
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::CloseSocket {
                reason: CloseReason::Reconnect
            }
        )));
        let (_, delay) = scheduled(&cmds, TimerId::Reconnect);
        assert_eq!(delay, 100, "首次重连用最小退避");
    }

    #[test]
    fn auth_timeout_reconnects() {
        let mut s = session();
        s.start();
        let cmds = s.on_connected();
        let (auth, _) = scheduled(&cmds, TimerId::AuthDeadline);
        let cmds = s.on_timer(TimerId::AuthDeadline, auth);
        assert_eq!(s.state(), State::Disconnected);
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::ScheduleTimer {
                id: TimerId::Reconnect,
                ..
            }
        )));
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let mut s = session();
        s.start();
        let mut delays = Vec::new();
        // 每次:连上后直接断开(模拟建链失败),记录重连延迟。
        for _ in 0..4 {
            let cmds = s.on_socket_closed();
            let (g, delay) = scheduled(&cmds, TimerId::Reconnect);
            delays.push(delay);
            // 重连到点 -> Connecting,再次失败。
            let cmds = s.on_timer(TimerId::Reconnect, g);
            assert!(has(&cmds, |c| matches!(c, Cmd::OpenSocket)));
        }
        assert_eq!(delays, vec![100, 200, 400, 800]);
        // 认证成功后重置退避。
        s.on_connected();
        s.provide_token("tok".into());
        s.on_auth_ok(42);
        let cmds = s.on_socket_closed();
        let (_, delay) = scheduled(&cmds, TimerId::Reconnect);
        assert_eq!(delay, 100, "认证成功后退避必须重置");
    }

    #[test]
    fn kick_is_terminal() {
        let mut s = session();
        s.start();
        s.on_connected();
        s.provide_token("tok".into());
        s.on_auth_ok(42);
        let cmds = s.on_kick();
        assert_eq!(s.state(), State::Kicked);
        assert!(s.is_terminal());
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::CloseSocket {
                reason: CloseReason::Kicked
            }
        )));
        // 终态后所有事件都被忽略,尤其不能重连。
        assert!(s.on_socket_closed().is_empty());
        assert!(s.on_timer(TimerId::Reconnect, 1).is_empty());
        assert!(s.on_foreground().is_empty());
    }

    #[test]
    fn unsupported_proto_is_fatal() {
        let mut s = session();
        s.start();
        s.on_connected();
        let cmds = s.on_unsupported_proto();
        assert_eq!(s.state(), State::Fatal);
        assert!(s.is_terminal());
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::CloseSocket {
                reason: CloseReason::Kicked
            }
        )));
    }

    #[test]
    fn background_pauses_and_foreground_resumes_timers() {
        let mut s = session();
        s.start();
        s.on_connected();
        s.provide_token("tok".into());
        let cmds = s.on_auth_ok(42);
        let (hb, _) = scheduled(&cmds, TimerId::Heartbeat);
        let (dead, _) = scheduled(&cmds, TimerId::DeadTimeout);

        let cmds = s.on_background();
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::CancelTimer {
                id: TimerId::Heartbeat,
                generation
            } if *generation == hb
        )));
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::CancelTimer {
                id: TimerId::DeadTimeout,
                generation
            } if *generation == dead
        )));
        // 后台期间旧定时器到点不得触发。
        assert!(s.on_timer(TimerId::Heartbeat, hb).is_empty());

        let cmds = s.on_foreground();
        let (_, after) = scheduled(&cmds, TimerId::Heartbeat);
        assert_eq!(after, 1_000);
    }

    #[test]
    fn network_changed_forces_immediate_reconnect_and_resets_backoff() {
        let mut s = session();
        s.start();
        s.on_connected();
        s.provide_token("tok".into());
        s.on_auth_ok(42);

        let cmds = s.on_network_changed();
        assert!(has(&cmds, |c| matches!(
            c,
            Cmd::CloseSocket {
                reason: CloseReason::Lifecycle
            }
        )));
        let (g, delay) = scheduled(&cmds, TimerId::Reconnect);
        assert_eq!(delay, 0, "切网后立即重连,不等退避");
        let cmds = s.on_timer(TimerId::Reconnect, g);
        assert!(has(&cmds, |c| matches!(c, Cmd::OpenSocket)));
        // 新连接再次失败:退避从最小值重新开始。
        let cmds = s.on_socket_closed();
        let (_, delay) = scheduled(&cmds, TimerId::Reconnect);
        assert_eq!(delay, 100);
    }

    #[test]
    fn auth_failed_asks_for_new_token_without_disconnect() {
        let mut s = session();
        s.start();
        s.on_connected();
        let cmds = s.on_auth_failed();
        assert!(has(&cmds, |c| matches!(c, Cmd::NeedToken)));
        assert_eq!(s.state(), State::Authenticating);
        // 换 token 后可以继续认证。
        s.provide_token("new".into());
        s.on_auth_ok(42);
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn stale_reconnect_timer_is_ignored() {
        let mut s = session();
        s.start();
        s.on_socket_closed();
        // 没有 pending reconnect generation 的随机 timer 不得开连接。
        assert!(s.on_timer(TimerId::Reconnect, 999).is_empty());
        assert_eq!(s.state(), State::Disconnected);
    }
}
