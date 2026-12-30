// Command cluster is a producer that goes on when another broker of a cluster
// takes over, and loses no message and stores none twice.
//
// It knows the addresses of all brokers, and Connect finds the one that serves
// clients. If the connection ends, nobody knows whether the last message was
// stored. So the producer connects again and sends it once more, with the same
// number, and the broker recognises it.
//
// This works with a single broker, too. With a cluster, stop the broker that
// serves clients in the meantime:
//
//	go run ./examples/cluster [-addr 10.0.0.1:7777,10.0.0.2:7777,10.0.0.3:7777]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	ironbus "github.com/ELares/IronBus/sdk/go"
)

// connect finds the broker that serves clients. If there is none yet, it asks
// all of them again until its time is over.
func connect(addrs string) (*ironbus.Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return ironbus.Connect(ctx, ironbus.Config{Addr: addrs})
}

func main() {
	addrs := flag.String("addr", ironbus.DefaultAddr, "the addresses of all brokers, with commas in between")
	flag.Parse()

	client, err := connect(*addrs)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}

	// Each run counts from 0 again, in a higher epoch than the one before.
	epoch := uint64(time.Now().UnixMilli())
	for number := uint64(0); number < 20; number++ {
		payload := fmt.Sprintf("order %d", number)
		var ack ironbus.ProduceAck
		for {
			ack, err = produce(client, payload, epoch, number)
			var refused *ironbus.ServerError
			if err == nil {
				break
			}
			if errors.As(err, &refused) {
				log.Fatalf("produce: %v", err)
			}
			fmt.Println("the connection has ended, looking for the broker that goes on")
			_ = client.Close()
			if client, err = connect(*addrs); err != nil {
				log.Fatalf("connect: %v", err)
			}
		}
		before := ""
		if ack.Duplicate {
			before = "already "
		}
		fmt.Printf("%s is %sstored at offset %d\n", payload, before, ack.Offset)
		time.Sleep(500 * time.Millisecond)
	}
	_ = client.Close()
}

// produce sends one message, with its number, and waits for the answer.
func produce(client *ironbus.Client, payload string, epoch, number uint64) (ironbus.ProduceAck, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	message := &ironbus.Message{Payload: []byte(payload)}
	return client.ProduceDedup(ctx, message, ironbus.Dedup{
		ProducerID: []byte("cluster-example"),
		Epoch:      epoch,
		Seq:        &number,
	})
}
