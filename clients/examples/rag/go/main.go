// RAG ingestion & retrieval on Kosha in Go: chunk pages with stable IDs,
// replace stale chunks on re-ingest, and retrieve highlighted passages.
//
//	export KOSHA_HOST=... KOSHA_API_KEY=...
//	go run .
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"strings"

	kosha "github.com/decover-tech/kosha/clients/go"
)

func chunkID(source string, n int) string {
	sum := sha256.Sum256([]byte(source))
	return fmt.Sprintf("c_%s_%d", hex.EncodeToString(sum[:])[:24], n)
}

func indexPages(ctx context.Context, ns *kosha.Namespace, source string, pages []string) (int, int64, error) {
	typed := ns.WithOptions(kosha.WithTypes(map[string]string{
		"source": "keyword",
		"chunk":  "integer",
		"page":   "integer",
	}))
	docs := make([]kosha.Doc, 0, len(pages))
	for i, page := range pages {
		text := strings.TrimSpace(page)
		if text == "" {
			continue
		}
		docs = append(docs, kosha.Doc{
			"id":     chunkID(source, len(docs)),
			"source": source,
			"chunk":  len(docs),
			"page":   i + 1,
			"text":   text,
		})
	}
	if len(docs) > 0 {
		if _, err := typed.Upsert(ctx, docs); err != nil {
			return 0, 0, err
		}
	}
	deleted, err := typed.DeleteWhere(ctx, kosha.AllOf(
		kosha.Eq("source", source),
		kosha.Range("chunk", kosha.Bounds{Gte: len(docs)}),
	))
	return len(docs), deleted, err
}

func main() {
	ctx := context.Background()
	client, err := kosha.NewClient()
	if err != nil {
		log.Fatal(err)
	}
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	docs := client.Namespace("rag-go-" + hex.EncodeToString(suffix))
	defer func() { _, _ = docs.Drop(ctx) }()

	schema := kosha.NaturalLanguageSchema()
	if _, err := docs.Create(ctx, &schema, true); err != nil {
		log.Fatal(err)
	}
	pages := []string{
		"Every employee gets 20 vacation days a year. Unused vacation days carry over to March.",
		"Sick leave is 10 days a year and needs no doctor's note for up to 3 days.",
	}
	n, deleted, err := indexPages(ctx, docs, "handbook.pdf", pages)
	if err != nil || n != 2 || deleted != 0 {
		log.Fatalf("initial index: chunks=%d deleted=%d err=%v", n, deleted, err)
	}
	res, err := docs.Search(ctx, "how many vacation days do I get?", kosha.SearchOptions{
		Limit:     3,
		Highlight: []string{"text"},
	})
	if err != nil || len(res.Hits) == 0 {
		log.Fatalf("search failed: %+v %v", res, err)
	}
	// Re-ingest shorter handbook; old page 2 chunk is pruned.
	n, deleted, err = indexPages(ctx, docs, "handbook.pdf", []string{"Vacation is now 25 days."})
	if err != nil || n != 1 || deleted < 1 {
		log.Fatalf("re-index: chunks=%d deleted=%d err=%v", n, deleted, err)
	}
	fmt.Println("rag (go): ok")
}
