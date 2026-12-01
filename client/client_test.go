package client

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
)

func TestConcurrentRequestLimitRejectsOverflowBeforeAdmission(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 2)}
	for range 2 {
		if err := client.reserveRequest(); err != nil {
			t.Fatalf("reserve within limit: %v", err)
		}
	}
	if err := client.reserveRequest(); !errors.Is(err, ErrClientBusy) {
		t.Fatalf("overflow error=%v, want ErrClientBusy", err)
	}
	client.releaseRequest()
	if err := client.reserveRequest(); err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	client.releaseRequest()
	client.releaseRequest()
}

func TestDoRejectsOverLimitRequestBeforeNetworkIO(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 1)}
	client.requestSlots <- struct{}{}
	request := v1.Request{Version: v1.Version, RequestID: "request-1", Operation: "health"}
	if _, err := client.Do(context.Background(), request); !errors.Is(err, ErrClientBusy) {
		t.Fatalf("over-limit Do error=%v, want ErrClientBusy before network access", err)
	}
}

func TestDoHonorsCancellationBeforeAdmission(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 1)}
	client.requestSlots <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := v1.Request{Version: v1.Version, RequestID: "request-1", Operation: "health"}
	if _, err := client.Do(ctx, request); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Do error=%v, want context.Canceled", err)
	}
}

func TestConcurrentRequestLimitRemainsBoundedUnderContention(t *testing.T) {
	const limit = 8
	client := &Client{requestSlots: make(chan struct{}, limit)}
	for range limit {
		if err := client.reserveRequest(); err != nil {
			t.Fatal("initial reservation:", err)
		}
	}

	const contenders = 64
	var wait sync.WaitGroup
	var successes, rejected int
	var resultMu sync.Mutex
	for range contenders {
		wait.Add(1)
		go func() {
			defer wait.Done()
			err := client.reserveRequest()
			resultMu.Lock()
			defer resultMu.Unlock()
			if errors.Is(err, ErrClientBusy) {
				rejected++
				return
			}
			if err != nil {
				t.Errorf("unexpected reservation error: %v", err)
				return
			}
			successes++
			client.releaseRequest()
		}()
	}
	wait.Wait()
	if successes != 0 || rejected != contenders {
		t.Fatalf("contenders admitted=%d rejected=%d, want admitted=0 rejected=%d", successes, rejected, contenders)
	}
	for range limit {
		client.releaseRequest()
	}
	if len(client.requestSlots) != 0 {
		t.Fatalf("request slots left occupied: %d", len(client.requestSlots))
	}
}

func TestConcurrentRequestLimitRejectsRequestsAfterClose(t *testing.T) {
	client := &Client{requestSlots: make(chan struct{}, 1)}
	if err := client.Close(); err != nil {
		t.Fatal("close client:", err)
	}
	if err := client.reserveRequest(); err == nil || err.Error() != "NekoDB client is closed" {
		t.Fatalf("closed client reservation error=%v", err)
	}
}
