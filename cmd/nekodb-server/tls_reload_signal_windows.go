//go:build windows

package main

import "os"

func tlsReloadSignals() (<-chan os.Signal, func()) {
	return nil, func() {}
}
