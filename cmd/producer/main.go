// Command producer reads live Wikipedia edits. For now it prints them;
// later steps will publish them to Kafka.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/leowotzak/kafka-demo/internal/wiki"
)

func main() {
	// Cancel the context on Ctrl-C so the stream closes cleanly.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Wikimedia asks clients to identify themselves with a name and a way to
	// contact the maintainer. Set WIKI_USER_AGENT to override.
	userAgent := os.Getenv("WIKI_USER_AGENT")
	if userAgent == "" {
		userAgent = "kafka-demo/0.1 (https://github.com/leowotzak/kafka-demo)"
	}

	err := wiki.Stream(ctx, userAgent, func(ev wiki.Event) {
		bot := ""
		if ev.Bot {
			bot = " [bot]"
		}
		fmt.Printf("%s  %-22s %-10s %s (%s%s)\n",
			ev.Meta.DT.Format("15:04:05"), ev.ServerName, ev.Type, ev.Title, ev.User, bot)
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
