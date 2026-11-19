package main

// 归档专项:端到端验证「热表 → 对象存储 → 异步导出 → 下载 → 过期」。
//
// 它需要改库(把消息的 ts 挪到封存月),所以要把 PG 地址传进来。标准套件
// 不连 PG —— 它只用客户端视角断言,那是对的;归档专项要制造一个「三个月前」
// 的世界,没有别的办法。
//
// 用法:
//   ./bin/e2e -archive -pg "postgres://postgres:postgres@127.0.0.1:55432/linkx?sslmode=disable"
//
// 前提:形态 A 或 B 已起,且 e2e/archiver.json / archiver-purge.json 存在。

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/plsenp/linkx/internal/caller"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	arcConv  = "g:e2e-arc"
	arcCount = 10 // 不含入群事件
)

func runArchive(pgDSN string) bool {
	if pgDSN == "" {
		fail("-archive 需要 -pg 指向 e2e 的 PG")
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, pgDSN)
	if err != nil {
		fatal("connect pg", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		fatal("ping pg", err)
	}

	// ---- 1. 建群 + 两个客户端 ----
	conn, err := grpc.NewClient(coreAddr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(callerE2E, callerToken)...)...)
	if err != nil {
		fatal("dial core", err)
	}
	defer func() { _ = conn.Close() }()
	conv := convv1.NewConvServiceClient(conn)

	if _, err := conv.CreateConv(ctx, &convv1.CreateConvRequest{ConvId: arcConv, OwnerUid: uidAlice}); err != nil {
		fatal("create conv", err)
	}
	alice, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect alice", err)
	}
	defer alice.Close()
	bob, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect bob", err)
	}
	defer bob.Close()
	alice.auth(tkAlice, "ios")
	bob.auth(tkBob, "android")

	if _, err := conv.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: arcConv, ActorUid: uidAlice, Uid: uidBob,
	}); err != nil {
		fatal("add member", err)
	}
	ok("归档套件:建群 %s 并加入 bob", arcConv)

	// ---- 2. 发 10 条并等落库 ----
	for i := 1; i <= arcCount; i++ {
		alice.sendMsg(arcConv, fmt.Sprintf("a%d", i), []byte(fmt.Sprintf("arc-%d", i)))
	}
	hist := alice.historyUntil(arcConv, arcCount+1, 20*time.Second)
	if n := len(hist.GetMsgs()); n != arcCount+1 {
		fail("落库 %d 条,期望 %d(含入群事件)", n, arcCount+1)
		return false
	}
	ok("%d 条消息已落库(含 1 条入群事件)", len(hist.GetMsgs()))

	// 归档之前 older 必须是 NONE。
	if st := alice.history(&gatewayv1.HistoryRequest{Conv: arcConv, Limit: 50}).GetOlder(); st != historyv1.OlderState_OLDER_STATE_UNSPECIFIED {
		fail("归档前 older=%v, want NONE", st)
	}

	// ---- 3. 把 ts 挪到封存月,跑一轮归档 ----
	//
	// 100 天前落在一个「整个月都早于 hot_window(72h)」的月份里,满足月对齐
	// 封存条件。注意 PG 里 100*86400*1000 是 integer 运算会溢出,必须转 bigint。
	if _, err := pool.Exec(ctx, `
		UPDATE conv_msg SET ts = ts - 100::bigint*86400*1000 WHERE conv_id = $1`, arcConv); err != nil {
		fatal("改 ts", err)
	}
	if !runArchiver("archiver.json") {
		return false
	}

	var hotRows int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg WHERE conv_id = $1`, arcConv).Scan(&hotRows); err != nil {
		fatal("count hot", err)
	}
	if hotRows != 0 {
		fail("归档后热表还有 %d 行", hotRows)
		return false
	}
	var coldObjects int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg_cold_index WHERE conv_id = $1`, arcConv).Scan(&coldObjects); err != nil {
		fatal("count cold", err)
	}
	if coldObjects != 1 {
		fail("冷索引 %d 行,期望 1", coldObjects)
		return false
	}
	ok("归档完成:热表清空,1 个冷对象")

	// ---- 4. 普通历史只能看到「更早的在冷区」 ----
	res := alice.history(&gatewayv1.HistoryRequest{Conv: arcConv, Limit: 50})
	if len(res.GetMsgs()) != 0 {
		fail("热表已空,List 却返回 %d 条", len(res.GetMsgs()))
		return false
	}
	if res.GetOlder() != historyv1.OlderState_OLDER_STATE_ARCHIVED {
		fail("热表空页时 older=%v, want ARCHIVED", res.GetOlder())
		return false
	}
	ok("List 返回空页 + older=ARCHIVED")

	// ---- 5. 建导出任务,拉最新 5 条 ----
	task := alice.createExport(&gatewayv1.ExportCreateRequest{
		Conv: arcConv, Direction: historyv1.Direction_DIRECTION_BACKWARD, Limit: 5,
	})
	if task.GetTaskId() == "" {
		fail("建导出任务没拿到 task_id")
		return false
	}
	done := alice.waitExport(task.GetTaskId(), 20*time.Second)
	if done.GetStatus() != historyv1.ExportStatus_EXPORT_STATUS_READY {
		fail("导出任务状态 %v, err=%s", done.GetStatus(), done.GetError())
		return false
	}
	if done.GetRows() != 5 || !done.GetHasMoreCold() {
		fail("导出 rows=%d has_more=%v, want 5/true", done.GetRows(), done.GetHasMoreCold())
		return false
	}
	if done.GetLastSeq() != arcCount+1 {
		fail("最新一段的 last_seq=%d, want %d", done.GetLastSeq(), arcCount+1)
		return false
	}
	ok("导出就绪:rows=%d 区间 [%d,%d] has_more=true",
		done.GetRows(), done.GetFirstSeq(), done.GetLastSeq())

	// ---- 6. 下载并解压 ----
	msgs, err := downloadExport(done)
	if err != nil {
		fail("下载导出对象: %v", err)
		return false
	}
	if len(msgs) != 5 {
		fail("下载到 %d 条,期望 5", len(msgs))
		return false
	}
	if msgs[0].Seq != done.GetFirstSeq() || msgs[4].Seq != done.GetLastSeq() {
		fail("下载内容区间 [%d,%d] 与任务声明 [%d,%d] 不符",
			msgs[0].Seq, msgs[4].Seq, done.GetFirstSeq(), done.GetLastSeq())
		return false
	}
	// 归档存的是原始 Content 线格式,取文本要解一层。
	if textOf(msgs[4].Body) != fmt.Sprintf("arc-%d", arcCount) {
		fail("最后一条 body=%q", textOf(msgs[4].Body))
		return false
	}
	ok("HTTP 下载并解压:5 条,首尾 seq 与任务声明一致")

	// ---- 6b. 令牌过期 → 重签 → 同一份产物还能下 ----
	//
	// 场景:客户端拿到 READY,隔了一夜才回来下载。令牌 TTL 1 小时早过了,
	// 直接下是 404。RefreshExport 就是「短 TTL」这个选择的配套 —— 没有它,
	// 用户一觉醒来链接就死了。
	if _, err := pool.Exec(ctx,
		`UPDATE conv_msg_cold_export SET token_expires_at = 0 WHERE task_id = $1`,
		done.GetTaskId()); err != nil {
		fatal("改 token_expires_at", err)
	}
	if err := downloadExpectStatus(done.GetDownloadPath(), done.GetDownloadToken(), http.StatusNotFound); err != nil {
		fail("令牌过期后下载: %v", err)
	} else {
		ok("令牌过期后下载返回 404")
	}

	refreshed := alice.getExport(done.GetTaskId(), true)
	switch {
	case refreshed.GetStatus() != historyv1.ExportStatus_EXPORT_STATUS_READY:
		fail("重签后状态 %v", refreshed.GetStatus())
		return false
	case refreshed.GetDownloadToken() == "":
		fail("重签后没有令牌")
		return false
	case refreshed.GetDownloadToken() == done.GetDownloadToken():
		fail("重签后令牌没变")
		return false
	case refreshed.GetRows() != done.GetRows() || refreshed.GetFirstSeq() != done.GetFirstSeq():
		fail("重签改变了任务内容:rows=%d first=%d", refreshed.GetRows(), refreshed.GetFirstSeq())
		return false
	}
	ok("RefreshExport 重签:新令牌,rows 与区间不变(不是新建任务)")

	// 新令牌必须真的能用。只断言「令牌变了」而不下载,等于没验。
	msgs2, err := downloadExport(refreshed)
	if err != nil {
		fail("用新令牌下载: %v", err)
		return false
	}
	if len(msgs2) != len(msgs) || msgs2[0].Seq != msgs[0].Seq ||
		msgs2[len(msgs2)-1].Seq != msgs[len(msgs)-1].Seq {
		fail("重签后下载内容与之前不一致")
		return false
	}
	ok("新令牌可以下载,内容与重签前一致")

	// 重签让旧令牌立刻失效。它是一条 UPDATE,不是「两个令牌并存」——
	// 多个有效令牌意味着泄漏面随重签次数线性增长。
	if err := downloadExpectStatus(done.GetDownloadPath(), done.GetDownloadToken(), http.StatusNotFound); err != nil {
		fail("旧令牌应当在重签后失效: %v", err)
	} else {
		ok("旧令牌在重签后失效")
	}

	// bob 是成员,但任务不是他的。归属校验与成员校验是两件事:
	// 前者问「这张票是不是你的」,后者问「你还能不能读这个会话」。
	if code := bob.getExportErr(done.GetTaskId(), true); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("重签别人的任务 code=%v, want FORBIDDEN", code)
	} else {
		ok("成员也不能重签别人的任务(FORBIDDEN)")
	}

	// 之后都用新令牌。
	done = refreshed

	// ---- 7. 接着拉更早的一段,应当到底 ----
	task2 := alice.createExport(&gatewayv1.ExportCreateRequest{
		Conv: arcConv, Direction: historyv1.Direction_DIRECTION_BACKWARD,
		Seq: done.GetFirstSeq(), Limit: 100,
	})
	done2 := alice.waitExport(task2.GetTaskId(), 20*time.Second)
	if done2.GetStatus() != historyv1.ExportStatus_EXPORT_STATUS_READY {
		fail("第二段状态 %v, err=%s", done2.GetStatus(), done2.GetError())
		return false
	}
	if done2.GetHasMoreCold() {
		fail("已经到底,has_more_cold 却是 true")
		return false
	}
	if done2.GetFirstSeq() != 1 {
		fail("第二段 first_seq=%d, want 1", done2.GetFirstSeq())
		return false
	}
	ok("续拉到底:区间 [1,%d] has_more=false", done2.GetLastSeq())

	// ---- 8. 非成员建导出被拒 ----
	carol, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect carol", err)
	}
	defer carol.Close()
	carol.auth(tkCarol, "web")
	if code := carol.createExportErr(&gatewayv1.ExportCreateRequest{Conv: arcConv}); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("非成员建导出 code=%v, want FORBIDDEN", code)
	} else {
		ok("非成员 carol 建导出被拒(FORBIDDEN)")
	}

	// ---- 9. 令牌无效时下载被拒 ----
	if err := downloadExpectStatus(done.GetDownloadPath(), "wrong-token", http.StatusNotFound); err != nil {
		fail("错误令牌: %v", err)
	} else {
		ok("错误令牌下载返回 404")
	}

	// ---- 10. 保留期过后:EXPIRED ----
	//
	// archiver-purge.json 把 retention 设成 1 秒,同一批冷对象立刻过期。
	if !runArchiver("archiver-purge.json") {
		return false
	}
	res = alice.history(&gatewayv1.HistoryRequest{Conv: arcConv, Limit: 50})
	if res.GetOlder() != historyv1.OlderState_OLDER_STATE_EXPIRED {
		fail("purge 之后 older=%v, want EXPIRED", res.GetOlder())
		return false
	}
	ok("purge 之后 older=EXPIRED(区分「到底了」与「已过期」)")

	// 已经就绪的导出产物不受 purge 影响:它有自己的 24 小时有效期,
	// 用户已经付了生成成本,不该因为底层数据到期就把链接撤掉。
	if err := downloadExpectStatus(done.GetDownloadPath(), done.GetDownloadToken(), http.StatusOK); err != nil {
		fail("purge 之后旧导出对象应当仍可下载: %v", err)
	} else {
		ok("purge 不影响已交付的导出对象(24 小时有效)")
	}

	// 再建一个任务:冷索引已经空了,worker 会产出一个 rows=0 的就绪任务。
	// 不报错是对的 —— 客户端按 rows=0 判断「真的没有了」,而 older=EXPIRED
	// 已经回答了「为什么没有」。
	task3 := alice.createExport(&gatewayv1.ExportCreateRequest{Conv: arcConv, Limit: 10})
	done3 := alice.waitExport(task3.GetTaskId(), 20*time.Second)
	if done3.GetStatus() != historyv1.ExportStatus_EXPORT_STATUS_READY {
		fail("冷区空后建任务状态 %v, err=%s", done3.GetStatus(), done3.GetError())
		return false
	}
	if done3.GetRows() != 0 || done3.GetDownloadPath() != "" {
		fail("冷区空后 rows=%d download=%q, want 0/空", done3.GetRows(), done3.GetDownloadPath())
		return false
	}
	ok("冷区清空后新建任务返回 READY + rows=0(不报错,也不给下载地址)")

	// ---- 11. GC:过期产物、过期任务行、孤儿对象、悬空索引 ----
	//
	// 四件事一次跑完:造完状态之后跑一轮 GC,再逐条断言。分开跑会让
	// 「谁删了谁」变得难以归因,而它们本来就共用一次列目录。
	blob, err := newBlobClient(ctx)
	if err != nil {
		fatal("连对象存储", err)
	}

	now := time.Now()
	// 11.1 产物过期:对象删掉,任务行留着(客户端要能看到「产物过期了」)。
	var doneKey string
	if err := pool.QueryRow(ctx,
		`SELECT object_key FROM conv_msg_cold_export WHERE task_id = $1`, done.GetTaskId()).Scan(&doneKey); err != nil {
		fatal("取 done 的 object_key", err)
	}
	// 设成一个**过去的正数**,不是 0:0 在表里的语义是「还没有过期时间」
	// (markReady 之前的状态),GC 用 `> 0` 把它排除在外。用一个确定的
	// 过去时刻才是「到期了」。
	if _, err := pool.Exec(ctx,
		`UPDATE conv_msg_cold_export SET object_expires_at = $2 WHERE task_id = $1`,
		done.GetTaskId(), now.Add(-time.Minute).UnixMilli()); err != nil {
		fatal("改 object_expires_at", err)
	}

	// 11.2 任务行过期(READY 超过 7 天):行和对象一起删。
	var done2Key string
	if err := pool.QueryRow(ctx,
		`SELECT object_key FROM conv_msg_cold_export WHERE task_id = $1`, done2.GetTaskId()).Scan(&done2Key); err != nil {
		fatal("取 done2 的 object_key", err)
	}
	if _, err := pool.Exec(ctx,
		`UPDATE conv_msg_cold_export SET created_at = $2 WHERE task_id = $1`,
		done2.GetTaskId(), now.Add(-8*24*time.Hour).UnixMilli()); err != nil {
		fatal("改 created_at", err)
	}

	// 11.3 两种孤儿 + 一个「长得不像我们写的」对象。
	const (
		orphanKey  = "ab/g:e2e-orphan/2020-01.1-9.jsonl.zst"
		unknownKey = "e2e/not-ours.bin"
	)
	if err := blob.put(ctx, orphanKey, 16); err != nil {
		fatal("造孤儿对象", err)
	}
	if err := blob.put(ctx, unknownKey, 16); err != nil {
		fatal("造陌生对象", err)
	}

	// 11.4 悬空索引:索引指向一个从来没写过的对象。来源几乎只有一个 ——
	// purge「先删对象、再删索引」中间崩了。
	const ghostConv = "g:e2e-ghost"
	ghostKey := "ab/" + ghostConv + "/2020-01.1-10.jsonl.zst"
	if _, err := pool.Exec(ctx, `
		INSERT INTO conv_msg_cold_index
			(conv_id, from_seq, to_seq, from_ts, to_ts, object_key, rows, bytes, created_at)
		VALUES ($1,1,10,$2,$3,$4,10,100,$2)`,
		ghostConv, now.Add(-86400*time.Second).UnixMilli(), now.Add(-80000*time.Second).UnixMilli(), ghostKey); err != nil {
		fatal("插悬空索引", err)
	}

	// 对象的 LastModified 由服务端决定,精度可能是秒;宽限期设 1 秒就必须
	// 真的等过一秒。这是「区分刚写的与很久以前的」唯一的手段。
	time.Sleep(1200 * time.Millisecond)
	if !runArchiverGC("archiver-gc.json") {
		return false
	}

	// 11.1 的断言
	if exists, err := blob.exists(ctx, doneKey); err != nil {
		fail("stat 过期产物: %v", err)
	} else if exists {
		fail("过期产物对象还在")
	} else {
		ok("GC 删掉过期产物对象")
	}
	var objKey string
	if err := pool.QueryRow(ctx,
		`SELECT object_key FROM conv_msg_cold_export WHERE task_id = $1`, done.GetTaskId()).Scan(&objKey); err != nil {
		fail("过期产物的任务行被删了(应当留着让客户端看到「产物过期」): %v", err)
	} else if objKey != "" {
		fail("object_key = %q, want 空", objKey)
	} else {
		ok("任务行保留,object_key 清空")
	}
	if err := downloadExpectStatus(done.GetDownloadPath(), done.GetDownloadToken(), http.StatusGone); err != nil {
		fail("产物过期后下载: %v", err)
	} else {
		ok("产物过期后下载 410(客户端据此重建,而不是重签)")
	}

	// 11.2 的断言
	var rowCount int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg_cold_export WHERE task_id = $1`, done2.GetTaskId()).Scan(&rowCount); err != nil {
		fatal("count done2", err)
	}
	if rowCount != 0 {
		fail("超过 7 天的 READY 任务行还在")
	} else {
		ok("GC 删掉过期任务行")
	}
	if exists, err := blob.exists(ctx, done2Key); err != nil {
		fail("stat done2 产物: %v", err)
	} else if exists {
		fail("行删了但产物对象还在(它再没有引用)")
	} else {
		ok("删行时连带删掉产物(不留孤儿)")
	}

	// 11.3 的断言
	if exists, err := blob.exists(ctx, orphanKey); err != nil {
		fail("stat 孤儿: %v", err)
	} else if exists {
		fail("孤儿归档对象没被删")
	} else {
		ok("GC 删掉孤儿归档对象")
	}
	if exists, err := blob.exists(ctx, unknownKey); err != nil {
		fail("stat 陌生对象: %v", err)
	} else if !exists {
		fail("GC 删了一个看不懂的对象 —— 它不该碰自己不认识的 key")
	} else {
		ok("GC 不碰看不懂的对象")
	}

	// 11.4 的断言
	var ghostRows int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg_cold_index WHERE conv_id = $1`, ghostConv).Scan(&ghostRows); err != nil {
		fatal("count ghost", err)
	}
	var ghostFloor int64
	if err := pool.QueryRow(ctx,
		`SELECT purged_before_seq FROM conv_msg_cold_floor WHERE conv_id = $1`, ghostConv).Scan(&ghostFloor); err != nil {
		fail("悬空索引没有留下水位(应当收敛成 EXPIRED): %v", err)
	} else if ghostRows != 0 || ghostFloor != 10 {
		fail("悬空索引 rows=%d floor=%d, want 0/10", ghostRows, ghostFloor)
	} else {
		ok("悬空索引:删行 + 水位推到 10(older 变 EXPIRED)")
	}

	return failed == 0
}

// runArchiverGC 跑一轮 GC。
func runArchiverGC(cfg string) bool {
	cmd := exec.Command("./bin/archiver", "-config", cfg, "-once", "-mode=gc")
	out, err := cmd.CombinedOutput()
	if err != nil {
		fail("跑 %s(GC)失败: %v\n%s", cfg, err, out)
		return false
	}
	return true
}

// runArchiver 跑一轮归档,失败时把 stderr 打出来。
func runArchiver(cfg string) bool {
	cmd := exec.Command("./bin/archiver", "-config", cfg, "-once")
	out, err := cmd.CombinedOutput()
	if err != nil {
		fail("跑 %s 失败: %v\n%s", cfg, err, out)
		return false
	}
	return true
}

type arcMsg struct {
	Seq    int64  `json:"seq"`
	Sender int64  `json:"sender"`
	Kind   string `json:"kind"`
	Body   []byte `json:"body"`
	TS     int64  `json:"ts"`
}

// downloadExport 走 HTTP 端点取文件并解压。
func downloadExport(t *historyv1.ExportTask) ([]arcMsg, error) {
	if t.GetDownloadPath() == "" {
		return nil, errors.New("任务没有下载地址")
	}
	url := coldBaseURL + t.GetDownloadPath()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+t.GetDownloadToken())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return nil, err
	}
	defer func() { _ = gz.Close() }()

	dec := json.NewDecoder(gz)
	var out []arcMsg
	for {
		var m arcMsg
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
}

func downloadExpectStatus(path, token string, want int) error {
	req, err := http.NewRequest(http.MethodGet, coldBaseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != want {
		return fmt.Errorf("status %d, want %d", resp.StatusCode, want)
	}
	return nil
}
