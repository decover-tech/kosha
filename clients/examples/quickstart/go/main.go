// Kosha quickstart: write ordinary documents, then search them.
//
//	go get github.com/decover-tech/kosha/clients/go@latest
//	export KOSHA_HOST=... KOSHA_API_KEY=...
//	go run .
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"

	kosha "github.com/decover-tech/kosha/clients/go"
)

func main() {
	ctx := context.Background()
	client, err := kosha.NewClient() // reads KOSHA_HOST and KOSHA_API_KEY
	if err != nil {
		log.Fatal(err)
	}
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	docs := client.Namespace("quickstart-"+hex.EncodeToString(suffix), kosha.WithTypes(map[string]string{"status": "keyword"}))
	if _, err := docs.Create(ctx, nil, true); err != nil {
		log.Fatal(err)
	}
	if _, err := docs.Upsert(ctx, []kosha.Doc{
		{"id": "1", "title": "breach of contract", "status": "open", "year": 2024},
		{"id": "2", "title": "merger antitrust review", "status": "closed", "year": 2023},
	}); err != nil {
		log.Fatal(err)
	}

	res, err := docs.Search(ctx, "breach", kosha.SearchOptions{Filter: kosha.Eq("status", "open"), Limit: 5})
	if err != nil {
		log.Fatal(err)
	}
	for _, hit := range res.Hits {
		fmt.Println(hit.ID, *hit.Score, hit.Document["title"])
	}
	if len(res.Hits) != 1 || res.Hits[0].ID != "1" {
		log.Fatalf("unexpected hits: %+v", res.Hits)
	}
	doc, found, err := docs.Get(ctx, "2")
	if err != nil || !found || doc["year"] != float64(2023) {
		log.Fatalf("get: %v %v %v", doc, found, err)
	}
	n, err := docs.Count(ctx, nil, true)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("count:", n.Count)
	if _, err := client.DeleteNamespace(ctx, docs.Name()); err != nil {
		log.Fatal(err)
	}
}
