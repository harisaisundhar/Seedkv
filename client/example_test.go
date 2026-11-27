package client_test

import (
	"context"
	"fmt"
	"log"

	"github.com/harisaisundhar/seedkv/client"
	"github.com/harisaisundhar/seedkv/internal/testcluster"
)

// cluster starts an in-process cluster so the examples run under go test.
// Real programs list their nodes' client addresses instead.
func cluster() ([]string, func()) {
	c, err := testcluster.Start(3)
	if err != nil {
		log.Fatal(err)
	}
	return c.Endpoints(), c.Stop
}

func Example_quickstart() {
	endpoints, stop := cluster() // e.g. []string{"127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"}
	defer stop()

	c, err := client.New(client.Config{Endpoints: endpoints})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()

	if _, err := c.Put(ctx, []byte("greeting"), []byte("hello")); err != nil {
		log.Fatal(err)
	}
	v, err := c.Get(ctx, []byte("greeting")) // linearizable by default
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(v))
	// Output: hello
}

func Example_cas() {
	endpoints, stop := cluster()
	defer stop()

	c, err := client.New(client.Config{Endpoints: endpoints})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()

	// Create the key only if it is absent, then move it 1 -> 2.
	ok, _, err := c.CAS(ctx, []byte("counter"), client.Absent, []byte("1"))
	fmt.Println("created:", ok, err)
	ok, cur, err := c.CAS(ctx, []byte("counter"), []byte("5"), []byte("6"))
	fmt.Printf("stale expect: %v (current %s) %v\n", ok, cur, err)
	ok, _, err = c.CAS(ctx, []byte("counter"), []byte("1"), []byte("2"))
	fmt.Println("swapped:", ok, err)
	// Output:
	// created: true <nil>
	// stale expect: false (current 1) <nil>
	// swapped: true <nil>
}
