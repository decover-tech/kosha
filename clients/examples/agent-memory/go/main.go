// Agent memory on Kosha in Go: remember, recall, recent, forget per user.
//
//	export KOSHA_HOST=... KOSHA_API_KEY=...
//	go run .
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"time"

	kosha "github.com/decover-tech/kosha/clients/go"
)

type Memory struct {
	ns *kosha.Namespace
}

func NewMemory(client *kosha.Client, namespace string) *Memory {
	return &Memory{
		ns: client.Namespace(namespace, kosha.WithTypes(map[string]string{
			"user_id": "keyword",
			"kind":    "keyword",
			"at":      "date",
		})),
	}
}

func (m *Memory) Setup(ctx context.Context) error {
	schema := kosha.NaturalLanguageSchema()
	fields := map[string]kosha.FieldSchema{
		"user_id": {Type: kosha.Ptr("keyword"), Stored: kosha.Ptr(true), Indexed: kosha.Ptr(true)},
		"kind":    {Type: kosha.Ptr("keyword"), Stored: kosha.Ptr(true), Indexed: kosha.Ptr(true)},
		"at":      {Type: kosha.Ptr("date"), Stored: kosha.Ptr(true), Indexed: kosha.Ptr(true)},
	}
	schema.Fields = &fields
	_, err := m.ns.Create(ctx, &schema, true)
	return err
}

func (m *Memory) Remember(ctx context.Context, userID, text, kind string) (string, error) {
	if kind == "" {
		kind = "fact"
	}
	buf := make([]byte, 8)
	_, _ = rand.Read(buf)
	id := hex.EncodeToString(buf)
	_, err := m.ns.Upsert(ctx, []kosha.Doc{{
		"id":      id,
		"user_id": userID,
		"kind":    kind,
		"text":    text,
		"at":      time.Now().UTC(),
	}})
	return id, err
}

func (m *Memory) Recall(ctx context.Context, userID, question string, limit int) ([]kosha.SearchHit, error) {
	res, err := m.ns.Search(ctx, question, kosha.SearchOptions{
		Filter: kosha.Eq("user_id", userID),
		Limit:  limit,
	})
	if err != nil {
		return nil, err
	}
	return res.Hits, nil
}

func (m *Memory) Forget(ctx context.Context, userID, memoryID string) (bool, error) {
	n, err := m.ns.DeleteWhere(ctx, kosha.AllOf(kosha.Eq("id", memoryID), kosha.Eq("user_id", userID)))
	return n > 0, err
}

func main() {
	ctx := context.Background()
	client, err := kosha.NewClient()
	if err != nil {
		log.Fatal(err)
	}
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	nsName := "agent-memory-go-" + hex.EncodeToString(suffix)
	mem := NewMemory(client, nsName)
	defer func() { _, _ = mem.ns.Drop(ctx) }()

	if err := mem.Setup(ctx); err != nil {
		log.Fatal(err)
	}
	prefID, err := mem.Remember(ctx, "ravi", "I prefer dark mode in every editor", "preference")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := mem.Remember(ctx, "asha", "I prefer light mode and large fonts", "preference"); err != nil {
		log.Fatal(err)
	}

	hits, err := mem.Recall(ctx, "ravi", "which editor theme does the user prefer?", 5)
	if err != nil {
		log.Fatal(err)
	}
	if len(hits) == 0 || hits[0].ID != prefID {
		log.Fatalf("expected top hit %q, got %+v", prefID, hits)
	}
	forgotten, err := mem.Forget(ctx, "ravi", prefID)
	if err != nil || !forgotten {
		log.Fatalf("forget failed: %v %v", forgotten, err)
	}
	fmt.Println("agent-memory (go): ok")
}
