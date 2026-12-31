// Command transactions publishes messages together with work that the broker
// knows nothing of: consumers get a message if, and only if, the work is done.
//
//	go run ./examples/transactions [-addr 127.0.0.1:7777]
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

func main() {
	addr := flag.String("addr", ironbus.DefaultAddr, "broker address")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := ironbus.Connect(ctx, ironbus.Config{Addr: *addr})
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// If a producer crashes in the middle of a transaction, the broker asks its
	// group what became of the work.
	if err := client.RegisterTransactionListener(ctx, "billing"); err != nil {
		log.Fatalf("register: %v", err)
	}

	// This stands for a database. In a real one, the id of the transaction goes
	// into the same change as the payment.
	paid := map[string]bool{}
	for _, order := range []struct {
		name  string
		price int
	}{{"a book", 20}, {"a house", 500_000}} {
		txn := ironbus.NewTxnID()
		message := &ironbus.Message{Payload: []byte("paid: " + order.name)}
		offset, err := client.Transact(ctx, txn, "", message, func() error {
			if order.price > 1000 {
				return errors.New("not enough money")
			}
			paid[txn] = true
			return nil
		})
		if err != nil {
			fmt.Printf("%s: nobody gets the message: %v\n", order.name, err)
			continue
		}
		fmt.Printf("%s: the message is at offset %d\n", order.name, offset)
	}

	// A producer does this from time to time, and after each start. Here, no
	// transaction is open, so there is nothing to answer.
	second, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	answered, err := client.RunTransactionListener(second, func(txn string) ironbus.TxnDecision {
		if paid[txn] {
			return ironbus.TxnCommit
		}
		return ironbus.TxnRollback
	})
	if err != nil {
		log.Fatalf("answer the broker's questions: %v", err)
	}
	fmt.Printf("answered %d questions about open transactions\n", answered)
}
