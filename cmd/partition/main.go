// Command partition prints which partition each key is sent to, using the
// same partitioner as the producer (Sarama's default hash partitioner).
//
//	go run ./cmd/partition en.wikipedia.org ja.wikipedia.org
//	go run ./cmd/partition -partitions 8 en.wikipedia.org
package main

import (
	"flag"
	"fmt"
	"log"

	"github.com/IBM/sarama"
)

func main() {
	partitions := flag.Int("partitions", 6, "number of partitions in the topic")
	flag.Parse()
	if flag.NArg() == 0 {
		log.Fatal("usage: partition [-partitions N] key [key...]")
	}

	partitioner := sarama.NewHashPartitioner("")
	for _, key := range flag.Args() {
		msg := &sarama.ProducerMessage{Key: sarama.StringEncoder(key)}
		p, err := partitioner.Partition(msg, int32(*partitions))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%-24s -> partition %d\n", key, p)
	}
}
