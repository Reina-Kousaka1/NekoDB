//go:build !windows

package main

import (
	"os"
	"syscall"
	"testing"
	"time"
)

func TestTLSReloadSignalsDeliversSIGHUP(t *testing.T) {
	signals, stop := tlsReloadSignals()
	defer stop()
	if signals == nil {
		t.Fatal("Unix reload signal channel is nil")
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP to test process: %v", err)
	}
	select {
	case signal := <-signals:
		if signal != syscall.SIGHUP {
			t.Fatalf("received signal %v, want SIGHUP", signal)
		}
	case <-time.After(time.Second):
		t.Fatal("SIGHUP was not delivered to the TLS reload channel")
	}
}
