//go:build darwin && direct_writer_benchmark

package lake

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

type directBenchmarkPGStats struct {
	Statements int    `json:"statements"`
	RoundTrips int    `json:"round_trips"`
	Startups   int    `json:"startups"`
	CPUNanos   uint64 `json:"cpu_ns"`
	CPUErrors  int    `json:"cpu_errors"`
	LastError  string `json:"last_cpu_error,omitempty"`
}

func (s directBenchmarkPGStats) subtract(before directBenchmarkPGStats) directBenchmarkPGStats {
	return directBenchmarkPGStats{
		Statements: s.Statements - before.Statements, RoundTrips: s.RoundTrips - before.RoundTrips,
		Startups: s.Startups - before.Startups, CPUNanos: s.CPUNanos - before.CPUNanos, CPUErrors: s.CPUErrors - before.CPUErrors,
		LastError: s.LastError,
	}
}

type directBenchmarkPGProxy struct {
	dsn              string
	clockTicksPerSec uint64
	mu               sync.Mutex
	stats            directBenchmarkPGStats
}

func (p *directBenchmarkPGProxy) snapshot() directBenchmarkPGStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

// The proxy accepts PostgreSQL v3 plaintext traffic from a single local test.
// Client messages, authentication and SQL data are forwarded without recording
// their contents. Only backend response message types and backend PIDs matter.
func startDirectBenchmarkPGProxy(t *testing.T, dsn string) *directBenchmarkPGProxy {
	t.Helper()
	target, err := url.Parse(dsn)
	if err != nil || !net.ParseIP(target.Hostname()).IsLoopback() || target.Port() == "" {
		t.Fatal("direct writer benchmark requires a loopback PostgreSQL URL with an explicit port")
	}
	clockTicksPerSec, err := unix.SysctlUint64("hw.tbfrequency")
	if err != nil || clockTicksPerSec == 0 {
		t.Fatal("cannot determine macOS Mach clock frequency")
	}
	upstream := target.Host
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	target.Host = listener.Addr().String()
	options := target.Query()
	options.Set("sslmode", "disable")
	target.RawQuery = options.Encode()
	proxy := &directBenchmarkPGProxy{dsn: target.String(), clockTicksPerSec: clockTicksPerSec}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var connections sync.WaitGroup
		defer connections.Wait()
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Go(func() { proxy.forward(client, upstream) })
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	return proxy
}

func (p *directBenchmarkPGProxy) forward(client net.Conn, upstream string) {
	defer client.Close()
	server, err := net.Dial("tcp", upstream)
	if err != nil {
		return
	}
	defer server.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(server, client)
		_ = server.Close()
	}()
	observer := directBenchmarkPGObserver{proxy: p}
	_, _ = io.Copy(client, io.TeeReader(server, &observer))
	_ = client.Close()
	<-done
}

type directBenchmarkPGObserver struct {
	proxy     *directBenchmarkPGProxy
	pid       uint32
	ready     bool
	cpu       uint64
	header    [5]byte
	headerLen int
	bodySize  int
	remaining int
	pidBytes  [4]byte
}

func (o *directBenchmarkPGObserver) Write(data []byte) (int, error) {
	total := len(data)
	for len(data) > 0 {
		if o.headerLen < len(o.header) {
			n := copy(o.header[o.headerLen:], data)
			data = data[n:]
			o.headerLen += n
			if o.headerLen < len(o.header) {
				break
			}
			size := binary.BigEndian.Uint32(o.header[1:])
			if size < 4 || size > 1<<30 {
				return 0, errors.New("invalid PostgreSQL backend message length")
			}
			o.bodySize = int(size - 4)
			o.remaining = o.bodySize
		}
		n := min(o.remaining, len(data))
		if o.header[0] == 'K' && o.bodySize-o.remaining < len(o.pidBytes) {
			copy(o.pidBytes[o.bodySize-o.remaining:], data[:n])
		}
		o.remaining -= n
		data = data[n:]
		if o.remaining == 0 {
			o.observe(o.header[0])
			o.headerLen = 0
		}
	}
	return total, nil
}

func (o *directBenchmarkPGObserver) observe(kind byte) {
	switch kind {
	case 'K': // BackendKeyData
		o.pid = binary.BigEndian.Uint32(o.pidBytes[:])
	case 'C': // CommandComplete, once for each completed SQL command
		o.proxy.mu.Lock()
		o.proxy.stats.Statements++
		o.proxy.mu.Unlock()
	case 'Z', 'G', 'W': // ReadyForQuery, CopyInResponse, CopyBothResponse
		cpu, err := directBenchmarkDarwinCPUTicks(o.pid)
		o.proxy.mu.Lock()
		defer o.proxy.mu.Unlock()
		if err != nil || cpu < o.cpu {
			o.proxy.stats.CPUErrors++
			if err != nil {
				o.proxy.stats.LastError = err.Error()
			} else {
				o.proxy.stats.LastError = "backend CPU counter decreased"
			}
		} else {
			o.proxy.stats.CPUNanos += (cpu - o.cpu) * 1_000_000_000 / o.proxy.clockTicksPerSec
			o.cpu = cpu
		}
		if kind == 'Z' && !o.ready {
			o.ready = true
			o.proxy.stats.Startups++
			return
		}
		o.proxy.stats.RoundTrips++
	}
}

func directBenchmarkLoadAverage() float64 {
	// Darwin's vm.loadavg contains three 32-bit fixed-point averages followed
	// by its 64-bit scale, at the next eight-byte-aligned offset.
	raw, err := unix.SysctlRaw("vm.loadavg")
	if err != nil || len(raw) != 24 {
		return 0
	}
	scale := binary.NativeEndian.Uint64(raw[16:])
	if scale == 0 {
		return 0
	}
	return float64(binary.NativeEndian.Uint32(raw[:4])) / float64(scale)
}
