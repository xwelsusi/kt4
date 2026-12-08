package main

import (
	"log"
	"os"
	"github.com/nats-io/stan.go"
)

func main() {
	file := "model.json"
	if len(os.Args) > 1 {
		file = os.Args[1]
	}

	data, err := os.ReadFile(file)
	if err != nil {
		log.Fatal(err)
	}

	sc, err := stan.Connect("test-cluster", "publisher", stan.NatsURL("nats://localhost:4222"))
	if err != nil {
		log.Fatal(err)
	}
	defer sc.Close()

	if err := sc.Publish("orders", data); err != nil {
		log.Fatal(err)
	}
	log.Println("Отправлено из файла", file)
}
