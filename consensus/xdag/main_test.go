package xdag

import (
	"os"
	"testing"
)

// TestMain runs the in-memory cluster tests with synchronous delivery (deterministic stepping);
// TestAsyncOutbox exercises the asynchronous outbound queues explicitly.
func TestMain(m *testing.M) {
	asyncSendDefault = false

	os.Exit(m.Run())
}
