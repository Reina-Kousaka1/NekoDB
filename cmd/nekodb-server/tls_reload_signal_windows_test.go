//go:build windows

package main

import "testing"

func TestTLSReloadSignalsAreUnavailableOnWindows(t *testing.T) {
	signals, stop := tlsReloadSignals()
	if signals != nil {
		t.Fatal("Windows should not expose an operating-system TLS reload signal")
	}
	stop()
}
