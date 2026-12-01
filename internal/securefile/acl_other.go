//go:build !windows

package securefile

func restrictPrivateFileACL(string) error { return nil }
