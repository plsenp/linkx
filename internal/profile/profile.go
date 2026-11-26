// Package profile 实现 ProfileService:用户资料的只读投影。
//
// 消息、会话、已读全链路只有 uid —— IM 不该拥有身份模型。但客户端要显示
// "谁发的",就必须有昵称和头像。两种做法:
//
//  1. 让客户端回查业务方(OA):第二个业务方接入时就要再拼一套,且每条消息
//     都要跨系统查一次;
//  2. linkx 存一份只读投影,由业务方在用户创建/改名/换头像/离职时同步。
//
// 这里选 2,表在 migrations/0013_user_profile.sql。投影不是权威数据,这决定了模块的三个边界:
//
//   - **写只有一个入口。** UpsertProfiles 只给被 caller 白名单显式授权的
//     业务方调(默认拒绝,见 internal/caller);资料冲突用"后写覆盖"就够,
//     因为同一个 uid 只可能归属一个业务系统。
//   - **读不到不算错。** BatchGetProfiles 不返回未知 uid,客户端用
//     "uid:<数字>" 兜底 —— 为此把"查不到"做成空结果,而不是 NotFound。
//   - **不缓存。** 资料读取是低频批量查询(渲染会话列表、群成员时一次拉),
//     加一层缓存就要处理"用户被删了缓存怎么办"的问题,不值得。
package profile

// MaxBatchGetUIDs 是 BatchGetProfiles 一次能查的 uid 上限。
//
// 它不是性能限制(PG 查 200 个整数是微秒级),而是用途限制:这个接口是给
// "渲染一屏消息的发送者"设计的,一次要几十个。允许一次查一万个,就会有人
// 拿它去做全量导出/全量刷新,而那条路我们没打算支持(网关侧同样按 200 截断)。
const MaxBatchGetUIDs = 200

// Profile 是一行用户资料投影。
//
// 字段与 proto 的 linkx.profile.v1.Profile 一一对应,但不直接复用 proto
// 结构:Store 的返回值一旦是 proto 消息,任何字段改动都会悄悄变成协议变更,
// 而且调用方容易把请求里的消息原样交给 Store(updated_ms 就是这么混进来的,
// 而它必须由服务端填)。在协议边界转换一次的成本很小。
type Profile struct {
	UID       int64
	Name      string
	Avatar    string
	UpdatedMS int64 // 毫秒时间戳,由 Store 在写时填
}
