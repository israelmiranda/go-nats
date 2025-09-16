package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type Order struct {
	Description string `json:"description"`
}

func NewOrders() []Order {
	var orders []Order
	for i := range 10 {
		orders = append(orders, Order{Description: fmt.Sprintf("order %v", i)})
	}
	return orders
}

func main() {
	nc, err := nats.Connect("connect.ngs.global", nats.UserCredentials("../user.creds"), nats.Name("Order Publisher"))
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:        "orders",
		Description: "Messages for orders",
		Subjects: []string{
			"orders.>",
		},
		MaxBytes: 1024 * 1024 * 1024,
	})
	if err != nil {
		log.Fatal(err)
	}

	orders := NewOrders()

	for i, order := range orders {
		rawOrder, err := json.Marshal(order)
		if err != nil {
			log.Println(err)
			continue
		}
		_, err = js.Publish(ctx, fmt.Sprintf("orders.%d", i), rawOrder)
		if err != nil {
			log.Println(err)
			continue
		}
		log.Printf("order %d sent to orders", i)
	}
}
