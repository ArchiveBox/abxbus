//go:build !darwin && (!linux || android)

package abxbus

func openSession(path string) *session {
	panic("Tachyon requires Linux or macOS")
}
