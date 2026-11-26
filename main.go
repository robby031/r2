package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"r2/config"
	"r2/internal"

	"github.com/joho/godotenv"
)

func main() {
	_ = godotenv.Load()
	ctx := context.Background()

	cfg := config.Load()
	r2, err := cfg.InitStorage(ctx)
	if err != nil {
		log.Fatal(err)
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	server := &http.Server{
		Addr:    fmt.Sprintf(":%s", port),
		Handler: internal.Router(r2),
		BaseContext: func(listener net.Listener) context.Context {
			return ctx
		},
		ErrorLog: log.Default(),
	}
	log.Println("port:" + port)
	log.Fatal(server.ListenAndServe())
}
