package main

import (
	"log"
	"net/http"

	"github.com/francis-hou/large-file-upload/backend/internal/httpapi"
	"github.com/francis-hou/large-file-upload/backend/internal/store"
	"github.com/francis-hou/large-file-upload/backend/internal/upload"
)

func main() {
	const addr = "127.0.0.1:8080"
	const root = "data"
	st, err := store.Open(root)
	if err != nil {
		log.Fatal(err)
	}
	svc, err := upload.New(st)
	if err != nil {
		log.Fatal(err)
	}
	handler := httpapi.New(st, svc, httpapi.Options{
		Root:        root,
		EnableDebug: true,
	})
	log.Printf("listening on http://%s", addr)
	log.Fatal(http.ListenAndServe(addr, handler))
}
