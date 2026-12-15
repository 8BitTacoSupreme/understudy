package hostload

import (
	"encoding/binary"
	"syscall"
	"testing"
	"time"
)

func TestParseProcLoadavg(t *testing.T) {
	got, err := parseProcLoadavg("0.52 0.58 0.59 1/389 12345\n")
	if err != nil {
		t.Fatalf("parseProcLoadavg: %v", err)
	}
	if got != 0.52 {
		t.Errorf("load1 = %v, want 0.52", got)
	}
	for _, bad := range []string{"", "abc 1 2"} {
		if _, err := parseProcLoadavg(bad); err == nil {
			t.Errorf("parseProcLoadavg(%q) returned no error", bad)
		}
	}
}

// darwinLoadavg builds the 24-byte 64-bit struct loadavg: uint32 ldavg[3], 4 bytes of padding, int64 fscale.
func darwinLoadavg(l0, l1, l2 uint32, fscale int64) []byte {
	b := make([]byte, 24)
	binary.LittleEndian.PutUint32(b[0:], l0)
	binary.LittleEndian.PutUint32(b[4:], l1)
	binary.LittleEndian.PutUint32(b[8:], l2)
	binary.LittleEndian.PutUint64(b[16:], uint64(fscale))
	return b
}

func TestParseDarwinLoadavg(t *testing.T) {
	got, err := parseDarwinLoadavg(darwinLoadavg(25600, 1, 2, 2048))
	if err != nil {
		t.Fatalf("parseDarwinLoadavg: %v", err)
	}
	if got != 12.5 {
		t.Errorf("load1 = %v, want 12.5", got)
	}
	if _, err := parseDarwinLoadavg(darwinLoadavg(25600, 1, 2, 2048)[:23]); err == nil {
		t.Error("23 bytes returned no error")
	}
	if _, err := parseDarwinLoadavg(darwinLoadavg(25600, 1, 2, 0)); err == nil {
		t.Error("fscale 0 returned no error")
	}
}

func TestRusageCPUAddsUserAndSystem(t *testing.T) {
	ru := &syscall.Rusage{
		Utime: syscall.NsecToTimeval(int64(time.Second)),
		Stime: syscall.NsecToTimeval(int64(2 * time.Second)),
	}
	if got := rusageCPU(ru); got != 3*time.Second {
		t.Errorf("rusageCPU = %v, want 3s", got)
	}
}

func TestReadCountsThisProcessesCPU(t *testing.T) {
	// Spin until 50 ms of CPU shows up, or a wall-clock deadline: a loaded host schedules
	// the loop late, so a fixed 100 ms of wall time is not 50 ms of CPU.
	a := Read()
	b := a
	for start := time.Now(); b.CPU-a.CPU < 50*time.Millisecond && time.Since(start) < 5*time.Second; {
		b = Read()
	}
	if d := b.CPU - a.CPU; d < 50*time.Millisecond {
		t.Errorf("CPU grew %v over a 5 s busy loop, want >= 50ms", d)
	}
	if b.LoadErr != "" {
		t.Errorf("LoadErr = %q, want empty", b.LoadErr)
	}
	if b.Load1 < 0 {
		t.Errorf("Load1 = %v, want >= 0", b.Load1)
	}
}
