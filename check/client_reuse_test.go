package check

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/beck-8/subs-check/config"
)

// fakeClientFactory 替换 createProxyClient，返回不建真实代理栈的 ProxyClient，
// 记录每次创建的 countingProxy，用于断言"每节点只建一次、且恰好关闭一次"。
type fakeClientFactory struct {
	creates atomic.Int32
	mu      sync.Mutex
	created []*countingProxy
}

func (f *fakeClientFactory) install(t *testing.T) {
	t.Helper()
	orig := createProxyClient
	createProxyClient = func(map[string]any) *ProxyClient {
		f.creates.Add(1)
		cp := &countingProxy{}
		f.mu.Lock()
		f.created = append(f.created, cp)
		f.mu.Unlock()
		bytesRead := new(uint64)
		return &ProxyClient{
			Client:    &http.Client{Timeout: 5 * time.Second},
			proxy:     cp,
			BytesRead: bytesRead,
		}
	}
	t.Cleanup(func() { createProxyClient = orig })
}

func (f *fakeClientFactory) snapshot() ([]*countingProxy, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*countingProxy(nil), f.created...), int(f.creates.Load())
}

// TestPipeline_ReusesClientAcrossStages 端到端验证共享 ProxyClient：
// 不设置 SUB_CHECK_SKIP，而是用本地 httptest 让 alive / speed 阶段真实跑通。
// 每个节点只应 CreateClient 一次（而非 alive/media/speed 各一次），且最终恰好关闭一次。
func TestPipeline_ReusesClientAcrossStages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/204":
			w.WriteHeader(http.StatusNoContent)
		case "/speed":
			_, _ = w.Write(make([]byte, 64<<10))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	const n = 20
	f := &fakeClientFactory{}
	f.install(t)

	withConfig(t, config.Config{
		Concurrent:      5,
		MediaConcurrent: 5,
		SpeedConcurrent: 5,
		AliveTestUrl:    srv.URL + "/204",
		SpeedTestUrl:    srv.URL + "/speed",
		MinSpeed:        0,
		DownloadMB:      1,
		DownloadTimeout: 5,
		Timeout:         2000,
		PrintProgress:   false,
	}, func() {
		pc := &ProxyChecker{results: make([]Result, 0)}
		results, err := pc.run(makePipelineProxies(n))
		if err != nil {
			t.Fatalf("run error: %v", err)
		}
		if len(results) != n {
			t.Fatalf("results = %d, want %d", len(results), n)
		}
	})

	created, total := f.snapshot()
	if total != n || len(created) != n {
		t.Fatalf("createProxyClient called %d times, want %d (one shared client per node)", total, n)
	}
	for i, cp := range created {
		if got := cp.closes.Load(); got != 1 {
			t.Errorf("client[%d] closed %d times, want exactly 1", i, got)
		}
	}
}

// TestPipeline_CancelClosesEveryClient 验证 SuccessLimit 取消时，
// 仍在队列中的节点 client 也会被 drain 关闭，不留下 watchdog/连接泄漏。
func TestPipeline_CancelClosesEveryClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/204":
			w.WriteHeader(http.StatusNoContent)
		case "/speed":
			_, _ = w.Write(make([]byte, 64<<10))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	const (
		input = 300
		limit = 5
	)
	f := &fakeClientFactory{}
	f.install(t)

	withConfig(t, config.Config{
		Concurrent:      10,
		MediaConcurrent: 5,
		SpeedConcurrent: 5,
		AliveTestUrl:    srv.URL + "/204",
		SpeedTestUrl:    srv.URL + "/speed",
		SuccessLimit:    limit,
		MinSpeed:        0,
		DownloadMB:      1,
		DownloadTimeout: 5,
		Timeout:         2000,
		PrintProgress:   false,
	}, func() {
		pc := &ProxyChecker{results: make([]Result, 0)}
		if _, err := pc.run(makePipelineProxies(input)); err != nil {
			t.Fatalf("run error: %v", err)
		}
	})

	// 取消后部分 alive worker 可能仍在收尾，轮询等待所有已建 client 关闭且不再新增。
	deadline := time.Now().Add(3 * time.Second)
	for {
		created, total := f.snapshot()
		closed := 0
		for _, cp := range created {
			if cp.closes.Load() >= 1 {
				closed++
			}
		}
		if total >= limit && len(created) == total && closed == total {
			for i, cp := range created {
				if got := cp.closes.Load(); got != 1 {
					t.Errorf("client[%d] closed %d times, want exactly 1", i, got)
				}
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: created=%d total=%d closed=%d", len(created), total, closed)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
