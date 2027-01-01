//go:build darwin || (linux && !android)

package abxbus

import (
	"os"
	"runtime"
	"sync"

	"github.com/ebitengine/purego"
)

// purego callback slots are permanent. Reuse one entry point and pass
// integer handles, never a Go pointer that Rust could retain after return.
var replyCallback = sync.OnceValue(func() uintptr {
	return purego.NewCallback(func(token uintptr, reply *byte) {
		ch, _ := replies.LoadAndDelete(token)
		ch.(chan *byte) <- reply
	})
})

func openSession(path string) *session {
	name := os.Getenv("ABXBUS_CORE_LIBRARY")
	if name == "" {
		name = "libabxbus_core.so"
		if runtime.GOOS == "darwin" {
			name = "libabxbus_core.dylib"
		}
	}
	lib, err := purego.Dlopen(name, purego.RTLD_NOW|purego.RTLD_LOCAL)
	if err != nil {
		panic(err)
	}
	var connect func(uint16, string) uintptr
	var disconnect func(uintptr)
	s := &session{callback: replyCallback()}
	purego.RegisterLibFunc(&connect, lib, "abxbus_connect")
	purego.RegisterLibFunc(&disconnect, lib, "abxbus_disconnect")
	purego.RegisterLibFunc(&s.request, lib, "abxbus_request_async")
	purego.RegisterLibFunc(&s.length, lib, "abxbus_reply_len")
	purego.RegisterLibFunc(&s.release, lib, "abxbus_release")
	s.client = connect(2, path)
	if s.client == 0 {
		panic("abxbus_connect failed")
	}
	// close_session releases registrations immediately. The client itself
	// must stay alive until even the last concurrent request has returned.
	runtime.AddCleanup(s, disconnect, s.client)
	return s
}
