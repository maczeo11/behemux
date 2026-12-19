//go:build integration

// Package testbroker runs disposable loopback NATS servers with private storage.
package testbroker

import (
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Broker struct {
	URL        string
	dir, route string
	cmd        *exec.Cmd
}

func address(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func Start(t testing.TB) *Broker {
	t.Helper()
	b := &Broker{URL: "nats://" + address(t), dir: t.TempDir()}
	b.Launch(t)
	return b
}

func Cluster(t testing.TB) map[string]*Broker {
	t.Helper()
	nodes := map[string]*Broker{}

	for _, name := range []string{"alpha", "beta", "gamma"} {
		b := &Broker{URL: "nats://" + address(t), dir: t.TempDir(), route: "nats://" + address(t)}
		nodes[name] = b
	}
	for name, b := range nodes {
		var routes []string
		for peer, node := range nodes {
			if peer != name {
				routes = append(routes, node.route)
			}
		}
		b.Launch(t, "--name", name, "--cluster_name", "test", "--cluster", b.route, "--routes", strings.Join(routes, ","))
	}
	return nodes
}

func (b *Broker) Launch(t testing.TB, extra ...string) {
	t.Helper()
	_, port, err := net.SplitHostPort(strings.TrimPrefix(b.URL, "nats://"))
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-a", "127.0.0.1", "-p", port, "-js", "-sd", b.dir}
	b.cmd = exec.Command("nats-server", append(args, extra...)...)
	var output strings.Builder
	b.cmd.Stderr = &output
	if err := b.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		b.Stop()
		if t.Failed() {
			t.Log(output.String())
		}
	})
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		nc, err := nats.Connect(b.URL, nats.Timeout(time.Second))
		if err == nil {
			nc.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("NATS startup timeout", b.URL)
}

func (b *Broker) Stop() {
	if b.cmd != nil {
		_ = b.cmd.Process.Kill()
		_ = b.cmd.Wait()
		b.cmd = nil
	}
}

func (b *Broker) Connect(t testing.TB) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(b.URL, nats.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}
