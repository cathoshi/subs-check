package check

import "testing"

// TestCloseResultClientClosesCarriedClient 验证流水线各出口对共享 ProxyClient
// 的关闭逻辑：优先关闭 Result 携带的 client，res 为 nil 时退回输入 client。
func TestCloseResultClientClosesCarriedClient(t *testing.T) {
	// res 携带的 client 应被关闭，fallback 不应被重复关闭
	carried := &countingProxy{}
	fallback := &countingProxy{}
	closeResultClient(
		&Result{client: &ProxyClient{proxy: carried}},
		&ProxyClient{proxy: fallback},
	)
	if n := carried.closes.Load(); n != 1 {
		t.Fatalf("carried closes = %d, want 1", n)
	}
	if n := fallback.closes.Load(); n != 0 {
		t.Fatalf("fallback closes = %d, want 0", n)
	}

	// res 为 nil 时关闭 fallback
	only := &countingProxy{}
	closeResultClient(nil, &ProxyClient{proxy: only})
	if n := only.closes.Load(); n != 1 {
		t.Fatalf("fallback closes = %d, want 1", n)
	}
}

// TestDrainHelpersCloseQueuedClients 验证流水线取消时，队列中残留的条目
// 会关闭其携带的 ProxyClient，避免 watchdog 与代理连接泄漏。
func TestDrainHelpersCloseQueuedClients(t *testing.T) {
	mediaIn := make(chan mediaEntry, 2)
	p1, p2 := &countingProxy{}, &countingProxy{}
	mediaIn <- mediaEntry{a: aliveResult{client: &ProxyClient{proxy: p1}}}
	mediaIn <- mediaEntry{a: aliveResult{client: &ProxyClient{proxy: p2}}}
	close(mediaIn)
	drainMediaEntries(mediaIn)
	if n := p1.closes.Load(); n != 1 {
		t.Fatalf("media p1 closes = %d, want 1", n)
	}
	if n := p2.closes.Load(); n != 1 {
		t.Fatalf("media p2 closes = %d, want 1", n)
	}

	itemIn := make(chan pipelineItem, 1)
	p3 := &countingProxy{}
	itemIn <- pipelineItem{r: Result{client: &ProxyClient{proxy: p3}}}
	close(itemIn)
	drainPipelineItems(itemIn)
	if n := p3.closes.Load(); n != 1 {
		t.Fatalf("item p3 closes = %d, want 1", n)
	}
}
