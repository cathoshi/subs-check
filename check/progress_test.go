package check

import (
	"testing"
	"time"
)

// TestPauseProgress_Handshake 验证 pauseProgress 通过 Req/Ack 与渲染 goroutine
// 握手，而不是依赖固定 sleep：慢帧间隔下也能立即确认暂停，且不死锁。
func TestPauseProgress_Handshake(t *testing.T) {
	resumeProgress()
	progressRendered.Store(false)
	t.Cleanup(func() {
		resumeProgress()
		progressActive.Store(false)
	})

	progressActive.Store(true)
	done := make(chan bool)
	// 模拟一个帧间隔远大于旧 150ms sleep 的渲染循环。
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-progressPauseReq:
				ackProgressPaused()
			case <-ticker.C:
			}
		}
	}()

	start := time.Now()
	pauseProgress()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("pauseProgress 握手耗时 %v，疑似仍在等待固定 sleep", elapsed)
	}
	if !progressPaused.Load() {
		t.Fatal("pauseProgress 后 progressPaused 应为 true")
	}

	done <- true
	progressActive.Store(false)
}

// TestPauseProgress_NoRenderer 验证未启用进度条时 pauseProgress 不阻塞。
func TestPauseProgress_NoRenderer(t *testing.T) {
	resumeProgress()
	progressActive.Store(false)
	start := time.Now()
	pauseProgress()
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("无渲染 goroutine 时 pauseProgress 不应阻塞，实际 %v", elapsed)
	}
}
