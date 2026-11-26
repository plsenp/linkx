-- 用户资料投影:uid → 昵称/头像。
--
-- 消息、会话、已读全链路只有 uid —— 这是对的(IM 不该拥有身份模型),
-- 但客户端要显示"谁发的",就必须有昵称和头像。让客户端回查业务方(OA)
-- 有两个具体代价:第二个业务方接入时就要再拼一套;而且每次渲染都要跨系统
-- 查一次。所以 linkx 存一份只读投影,由业务方在用户创建/改名/换头像/离职时
-- 同步(ProfileService.UpsertProfiles)。
--
-- **投影不是权威数据**,这决定了表长什么样:
--
--   - 谁写:只有被 caller 白名单显式授权的业务方。默认拒绝,漏配只会导致
--     写不进来,不会导致谁都能写(见 internal/profile/service.go);
--   - 写什么:只有 name / avatar。部门、职位这类组织信息属于业务方,
--     linkx 不复制 —— 复制得越多,离职后要清理的面就越大;
--   - 冲突:后写覆盖。同一个 uid 只可能归属一个业务系统,不需要版本号,
--     也不需要冲突解决;
--   - 读不到:未知 uid 不返回(而不是报错),客户端用 "uid:1001" 兜底。
--
-- 不建外键、不建用户表:uid 是外部系统的概念,linkx 这里只是一张缓存视图。
--
-- updated_ms 由服务端(ProfileService)在写入时填,不接受调用方传 ——
-- 客户端可以拿它判断本地资料缓存是否过期。用业务方时钟会让机器间的时间差
-- 变成资料版本乱序。

CREATE TABLE IF NOT EXISTS user_profile (
    uid        bigint PRIMARY KEY,
    name       text   NOT NULL DEFAULT '',
    avatar     text   NOT NULL DEFAULT '',
    updated_ms bigint NOT NULL
);

COMMENT ON TABLE user_profile IS
    '用户资料只读投影。业务方是权威,linkx 仅缓存;后写覆盖,updated_ms 由服务端填';
