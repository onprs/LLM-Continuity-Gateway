//go:build windows

package main

import "os"

func makeReloadSignalChannel() <-chan os.Signal {
	return make(chan os.Signal)
}
