package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/harisaisundhar/seedkv/client"
	"github.com/harisaisundhar/seedkv/internal/testcluster"
)

// TestEndToEnd runs three real servers on loopback: writes, reads, CAS, a
// leader crash, and a write that succeeds once the cluster elects again.
func TestEndToEnd(t *testing.T) {
	c, err := testcluster.Start(3)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	cl, err := client.New(client.Config{Endpoints: c.Endpoints()})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := cl.Put(ctx, []byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if v, err := cl.Get(ctx, []byte("a")); err != nil || string(v) != "1" {
		t.Fatalf("get a = %q, %v", v, err)
	}
	if ok, cur, err := cl.CAS(ctx, []byte("a"), []byte("0"), []byte("2")); err != nil || ok || string(cur) != "1" {
		t.Fatalf("cas with wrong expect = %v %q %v", ok, cur, err)
	}
	if ok, _, err := cl.CAS(ctx, []byte("a"), []byte("1"), []byte("2")); err != nil || !ok {
		t.Fatalf("cas = %v %v", ok, err)
	}

	leader, err := c.WaitLeader(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(leader); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Put(ctx, []byte("b"), []byte("after failover")); err != nil {
		t.Fatalf("put after killing leader %d: %v", leader, err)
	}
	for _, k := range []string{"a", "b"} {
		if _, err := cl.Get(ctx, []byte(k)); err != nil {
			t.Fatalf("get %s after failover: %v", k, err)
		}
	}
	if err := cl.Delete(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Get(ctx, []byte("a")); err != client.ErrNotFound {
		t.Fatalf("get deleted key: %v, want ErrNotFound", err)
	}
}
