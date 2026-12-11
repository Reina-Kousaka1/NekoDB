//go:build !linux && !windows

package main

func detectMount(string) (mountClass, error) {
	return mountUnknown, nil
}
