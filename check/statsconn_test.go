package check

import (
	"net"
	"sync/atomic"
	"testing"

	"github.com/juju/ratelimit"
)

// stubConn 每次 Read 只返回固定 payload，模拟底层连接小包读取。
type stubConn struct {
	net.Conn
	payload []byte
}

func (c *stubConn) Read(b []byte) (int, error) {
	return copy(b, c.payload), nil
}

func (c *stubConn) Close() error { return nil }

// TestStatsConn_CountsActualBytes 验证 statsConn 按实际读取字节数计数，
// 而不是按调用方传入的缓冲区容量(len(b))。
func TestStatsConn_CountsActualBytes(t *testing.T) {
	var bytesRead uint64
	bucket := ratelimit.NewBucketWithRate(1<<30, 1<<30) // 足够大，不阻塞
	conn := &statsConn{
		Conn:      &stubConn{payload: []byte("abc")}, // 每次仅 3 字节
		bytesRead: &bytesRead,
		bucket:    bucket,
	}

	bigBuf := make([]byte, 4096) // 缓冲区远大于实际读取量
	for i := 0; i < 10; i++ {
		n, err := conn.Read(bigBuf)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if n != 3 {
			t.Fatalf("Read n = %d, want 3", n)
		}
	}

	if got := atomic.LoadUint64(&bytesRead); got != 30 {
		t.Fatalf("bytesRead = %d, want 30 (按实际字节数计数)", got)
	}
}
