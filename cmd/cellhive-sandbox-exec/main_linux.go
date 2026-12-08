package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"cellhive/internal/sandboxexec"
)

func main() {
	if len(os.Args) != 3 {
		log.Fatal("usage: cellhive-sandbox-exec PORT TOKEN_FILE")
	}
	port, err := strconv.ParseUint(os.Args[1], 10, 16)
	if err != nil || port == 0 {
		log.Fatal("invalid port")
	}
	token, err := os.ReadFile(os.Args[2])
	if err != nil || len(token) == 0 {
		log.Fatal("process service token unavailable")
	}
	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           sandboxexec.Handler(string(token)),
		ReadHeaderTimeout: 5 * time.Second,
		MaxHeaderBytes:    48 << 10,
	}
	log.Fatal(server.ListenAndServe())
}
