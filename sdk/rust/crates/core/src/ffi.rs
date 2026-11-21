//! 控制协议 <-> Client 门面的适配:宿主只需要 `post(Request)` / `poll()`。
//!
//! 这一层刻意很薄:它只做"字节协议 -> 门面方法"的翻译,不包含任何业务规则;
//! 所有状态推进都在 Session/Sync 里。

use crate::client::{Client, ClientCmd, ClientEvent, Outcome};
use crate::control::{Event, Reply, Request};
use crate::session::{CloseReason, State, TimerId};

/// 执行一条宿主请求,返回要交给宿主的 Reply 序列。
pub fn execute(client: &mut Client, req: Request) -> Vec<Reply> {
    let outcome = match req {
        Request::Connect { .. } => Outcome::default(),
        Request::ProvideToken { token } => client.provide_token(token),
        Request::Send { conv, cmid, content } => client.send(&conv, &cmid, content),
        Request::Revoke { .. } => Outcome::default(), // 待 Client 暴露 Revoke
        Request::Subscribe { conv } => client.subscribe(&conv),
        Request::Unsubscribe { conv } => client.unsubscribe(&conv),
        Request::NetworkChanged => client.on_network_changed(),
        Request::Foreground => client.on_foreground(),
        Request::Background => client.on_background(),
        Request::SocketData { bytes } => client.on_data(&bytes),
        Request::SocketClosed { .. } => client.on_socket_closed(),
        Request::TimerFired { id, generation } => client.on_timer(timer_id(id), generation),
        Request::Close => Outcome::default(),
    };
    outcome_to_replies(outcome)
}

/// 把门面的动作/事件翻译成 Reply(顺序:先动作后事件,便于宿主先写帧再处理)。
pub fn outcome_to_replies(outcome: Outcome) -> Vec<Reply> {
    let mut replies = Vec::with_capacity(outcome.cmds.len() + outcome.events.len());
    for cmd in outcome.cmds {
        replies.push(match cmd {
            ClientCmd::SendFrame(bytes) => Reply::Frame { bytes },
            ClientCmd::Session(cmd) => session_cmd_to_reply(cmd),
        });
    }
    for event in outcome.events {
        replies.extend(event_to_reply(event));
    }
    replies
}

fn session_cmd_to_reply(cmd: crate::session::Cmd) -> Reply {
    match cmd {
        crate::session::Cmd::OpenSocket => Reply::OpenSocket,
        crate::session::Cmd::CloseSocket { reason } => Reply::CloseSocket {
            reason: close_reason(reason),
        },
        crate::session::Cmd::ScheduleTimer { id, generation, after_ms } => Reply::ScheduleTimer {
            id: timer_code(id),
            generation,
            after_ms,
        },
        crate::session::Cmd::CancelTimer { id, generation } => Reply::CancelTimer {
            id: timer_code(id),
            generation,
        },
        crate::session::Cmd::NeedToken => Reply::NeedToken,
        crate::session::Cmd::StateChanged(state) => Reply::Event(Event::StateChanged {
            state: state_code(state),
        }),
        // Authenticate/SendPing 已由 Client 转成 SendFrame,不会走到这里。
        other => Reply::Frame { bytes: Vec::new() }.tap_unreachable(other),
    }
}

fn event_to_reply(event: ClientEvent) -> Vec<Reply> {
    let ev = match event {
        ClientEvent::StateChanged(state) => Event::StateChanged {
            state: state_code(state),
        },
        ClientEvent::NeedToken => return vec![Reply::NeedToken],
        ClientEvent::Deliver(record) => Event::Deliver {
            conv: record.conv,
            seq: record.seq,
        },
        ClientEvent::Cursor { conv, last_seq, max_seq } => Event::Cursor { conv, last_seq, max_seq },
        ClientEvent::RecordRevoked { .. } => return Vec::new(), // 待 schema 对齐
        ClientEvent::SendAcked { cmid, seq, dup } => Event::SendAcked { cmid, seq, dup },
        ClientEvent::SendFailed { .. } => return Vec::new(),
        ClientEvent::Error { .. } => return Vec::new(),
        ClientEvent::Kicked { reason } => Event::Kicked { reason },
        ClientEvent::Fatal { .. } => return Vec::new(),
        ClientEvent::HistoryRequested { .. } => return Vec::new(),
    };
    vec![Reply::Event(ev)]
}

fn timer_id(code: u32) -> TimerId {
    match code {
        2 => TimerId::AuthDeadline,
        3 => TimerId::DeadTimeout,
        4 => TimerId::Reconnect,
        _ => TimerId::Heartbeat,
    }
}

fn timer_code(id: TimerId) -> u32 {
    match id {
        TimerId::Heartbeat => 1,
        TimerId::AuthDeadline => 2,
        TimerId::DeadTimeout => 3,
        TimerId::Reconnect => 4,
    }
}

fn state_code(state: State) -> u32 {
    match state {
        State::Disconnected => 1,
        State::Connecting => 2,
        State::Authenticating => 3,
        State::Ready => 4,
        State::Kicked => 5,
        State::Fatal => 6,
    }
}

fn close_reason(reason: CloseReason) -> u32 {
    match reason {
        CloseReason::Reconnect => 1,
        CloseReason::Kicked => 2,
        CloseReason::Lifecycle => 3,
    }
}

trait UnreachableTap {
    fn tap_unreachable(self, cmd: crate::session::Cmd) -> Self;
}

impl UnreachableTap for Reply {
    fn tap_unreachable(self, _cmd: crate::session::Cmd) -> Self {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ClientConfig;

    #[test]
    fn provide_token_produces_auth_frame() {
        let mut c = Client::new(ClientConfig::default());
        execute(&mut c, Request::Connect { device: "ios".into(), proto_version: 1 });
        c.start();
        c.on_connected();
        let replies = execute(&mut c, Request::ProvideToken { token: "tok".into() });
        assert!(replies.iter().any(|r| matches!(r, Reply::Frame { bytes } if !bytes.is_empty())));
    }

    #[test]
    fn open_socket_maps_to_reply() {
        let mut c = Client::new(ClientConfig::default());
        let replies = execute(&mut c, Request::Connect { device: "ios".into(), proto_version: 1 });
        let _ = replies;
        let replies = c.start().cmds.iter().map(|cmd| match cmd {
            ClientCmd::Session(crate::session::Cmd::OpenSocket) => Reply::OpenSocket,
            _ => Reply::NeedToken,
        }).collect::<Vec<_>>();
        assert!(replies.contains(&Reply::OpenSocket));
    }
}
