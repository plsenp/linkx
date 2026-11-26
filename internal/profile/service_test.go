package profile

// Service 单测:用 fake store 验证协议边界,不碰 PG。
//
// 分工:这里验"Service 做了什么"(字段映射、uid 校验、截断、错误映射),
// 真 PG 上"upsert 到底会不会覆盖"由 store_integration_test.go 验。
// 两边都过才说明链路对;只测一边都是自说自话。

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	profilev1 "github.com/plsenp/linkx/proto/linkx/profile/v1"
)

// fakeStore 用内存 map 模拟投影表的 upsert / 批量读语义。
type fakeStore struct {
	profiles map[int64]Profile
	upCalls  [][]Profile
	getCalls [][]int64
	upErr    error
	getErr   error
}

func newFakeStore() *fakeStore {
	return &fakeStore{profiles: make(map[int64]Profile)}
}

func (f *fakeStore) UpsertProfiles(_ context.Context, ps []Profile) (int, error) {
	f.upCalls = append(f.upCalls, append([]Profile(nil), ps...))
	if f.upErr != nil {
		return 0, f.upErr
	}
	now := time.Now().UnixMilli()
	for _, p := range ps {
		p.UpdatedMS = now
		f.profiles[p.UID] = p
	}
	return len(ps), nil
}

func (f *fakeStore) BatchGetProfiles(_ context.Context, uids []int64) ([]Profile, error) {
	f.getCalls = append(f.getCalls, append([]int64(nil), uids...))
	if f.getErr != nil {
		return nil, f.getErr
	}
	out := make([]Profile, 0, len(uids))
	for _, uid := range uids {
		if p, ok := f.profiles[uid]; ok {
			out = append(out, p)
		}
	}
	return out, nil
}

func newTestService(st ProfileStore) *Service {
	return NewService(ServiceConfig{
		Store:  st,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func upsertReq(ps ...*profilev1.Profile) *profilev1.UpsertProfilesRequest {
	return &profilev1.UpsertProfilesRequest{Profiles: ps}
}

// 幂等:同一批重放两次,结果不变、行数不变(updated_ms 会被刷新,
// 它记录的是最后一次同步时间,不是内容版本)。
func TestUpsertProfilesIsIdempotent(t *testing.T) {
	st := newFakeStore()
	svc := newTestService(st)
	req := upsertReq(
		&profilev1.Profile{Uid: 1001, Name: "张三", Avatar: "a.png"},
		&profilev1.Profile{Uid: 1002, Name: "李四"},
	)

	for i := 1; i <= 2; i++ {
		res, err := svc.UpsertProfiles(context.Background(), req)
		if err != nil {
			t.Fatalf("第 %d 次 upsert: %v", i, err)
		}
		if res.GetUpserted() != 2 {
			t.Fatalf("第 %d 次 upserted = %d, want 2", i, res.GetUpserted())
		}
	}
	if len(st.profiles) != 2 {
		t.Fatalf("重放后行数 = %d, want 2", len(st.profiles))
	}
	if got := st.profiles[1001]; got.Name != "张三" || got.Avatar != "a.png" {
		t.Fatalf("1001 = %+v", got)
	}

	// 覆盖:同一个 uid 再来一次不同内容,值必须被替换而不是被忽略。
	if _, err := svc.UpsertProfiles(context.Background(), upsertReq(
		&profilev1.Profile{Uid: 1001, Name: "张三丰"},
	)); err != nil {
		t.Fatalf("覆盖 upsert: %v", err)
	}
	if got := st.profiles[1001]; got.Name != "张三丰" || got.Avatar != "" {
		t.Fatalf("覆盖后 1001 = %+v", got)
	}
}

// updated_ms 由服务端填:调用方在请求里传了也不采用,不能透传给 Store。
func TestUpsertProfilesIgnoresCallerUpdatedMS(t *testing.T) {
	st := newFakeStore()
	svc := newTestService(st)

	res, err := svc.UpsertProfiles(context.Background(), upsertReq(
		&profilev1.Profile{Uid: 1001, Name: "张三", UpdatedMs: 123456789},
	))
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if res.GetUpserted() != 1 {
		t.Fatalf("upserted = %d, want 1", res.GetUpserted())
	}
	if got := st.upCalls[0][0].UpdatedMS; got != 0 {
		t.Fatalf("Store 收到的 updated_ms = %d, want 0(由 Store 自己填)", got)
	}
}

// uid 必须为正:这类数据一旦写进来,没有任何查询会命中它。
func TestUpsertProfilesRejectsNonPositiveUID(t *testing.T) {
	st := newFakeStore()
	svc := newTestService(st)

	for _, uid := range []int64{0, -1} {
		_, err := svc.UpsertProfiles(context.Background(), upsertReq(
			&profilev1.Profile{Uid: 1001, Name: "正常"},
			&profilev1.Profile{Uid: uid, Name: "脏数据"},
		))
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("uid=%d 的错误 = %v, want InvalidArgument", uid, err)
		}
	}
	if len(st.upCalls) != 0 {
		t.Fatalf("校验失败却调用了 Store %d 次", len(st.upCalls))
	}
}

func TestUpsertProfilesEmptyBatch(t *testing.T) {
	st := newFakeStore()
	svc := newTestService(st)

	res, err := svc.UpsertProfiles(context.Background(), upsertReq())
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if res.GetUpserted() != 0 {
		t.Fatalf("upserted = %d, want 0", res.GetUpserted())
	}
	if len(st.upCalls) != 0 {
		t.Fatalf("空批不该调到 Store,实际调了 %d 次", len(st.upCalls))
	}
}

func TestUpsertProfilesStoreErrorIsUnavailable(t *testing.T) {
	st := newFakeStore()
	st.upErr = errors.New("pg down")
	svc := newTestService(st)

	_, err := svc.UpsertProfiles(context.Background(), upsertReq(
		&profilev1.Profile{Uid: 1001, Name: "张三"},
	))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("错误 = %v, want Unavailable", err)
	}
}

// 一次最多查 200 个 uid:超出截断,且在 Service(进查询之前)就截断。
func TestBatchGetProfilesTruncates(t *testing.T) {
	st := newFakeStore()
	uids := make([]int64, MaxBatchGetUIDs+50)
	for i := range uids {
		uids[i] = int64(i + 1)
		st.profiles[uids[i]] = Profile{UID: uids[i], Name: "n"}
	}
	svc := newTestService(st)

	res, err := svc.BatchGetProfiles(context.Background(),
		&profilev1.BatchGetProfilesRequest{Uids: uids})
	if err != nil {
		t.Fatalf("batch get: %v", err)
	}
	if len(st.getCalls) != 1 || len(st.getCalls[0]) != MaxBatchGetUIDs {
		t.Fatalf("Store 收到 %d 个 uid, want %d(Service 未截断)", len(st.getCalls[0]), MaxBatchGetUIDs)
	}
	if len(res.GetProfiles()) != MaxBatchGetUIDs {
		t.Fatalf("返回 %d 条, want %d", len(res.GetProfiles()), MaxBatchGetUIDs)
	}
}

// 未知 uid 不返回,也不产生占位行:客户端用 "uid:<数字>" 兜底。
func TestBatchGetProfilesUnknownUIDOmitted(t *testing.T) {
	st := newFakeStore()
	st.profiles[1001] = Profile{UID: 1001, Name: "张三", Avatar: "a.png", UpdatedMS: 42}
	svc := newTestService(st)

	res, err := svc.BatchGetProfiles(context.Background(),
		&profilev1.BatchGetProfilesRequest{Uids: []int64{1001, 9999}})
	if err != nil {
		t.Fatalf("batch get: %v", err)
	}
	ps := res.GetProfiles()
	if len(ps) != 1 {
		t.Fatalf("返回 %d 条, want 1(未知 uid 不出现)", len(ps))
	}
	// 字段映射必须完整:续写 proto 时这里会先红。
	if ps[0].GetUid() != 1001 || ps[0].GetName() != "张三" ||
		ps[0].GetAvatar() != "a.png" || ps[0].GetUpdatedMs() != 42 {
		t.Fatalf("profile = %+v", ps[0])
	}
}

func TestBatchGetProfilesEmpty(t *testing.T) {
	st := newFakeStore()
	svc := newTestService(st)

	res, err := svc.BatchGetProfiles(context.Background(), &profilev1.BatchGetProfilesRequest{})
	if err != nil {
		t.Fatalf("batch get: %v", err)
	}
	if len(res.GetProfiles()) != 0 {
		t.Fatalf("返回 %d 条, want 0", len(res.GetProfiles()))
	}
	if len(st.getCalls) != 0 {
		t.Fatalf("空请求不该调到 Store,实际调了 %d 次", len(st.getCalls))
	}
}

func TestBatchGetProfilesStoreErrorIsUnavailable(t *testing.T) {
	st := newFakeStore()
	st.getErr = errors.New("pg down")
	svc := newTestService(st)

	_, err := svc.BatchGetProfiles(context.Background(),
		&profilev1.BatchGetProfilesRequest{Uids: []int64{1001}})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("错误 = %v, want Unavailable", err)
	}
}
