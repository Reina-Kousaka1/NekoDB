package containersmoke

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/client"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
)

func TestContainerRoundTrip(t *testing.T) {
	address := os.Getenv("NEKODB_SMOKE_ADDRESS")
	if address == "" {
		t.Skip("container smoke test is enabled only by the isolated CI job")
	}
	duplicateText := os.Getenv("NEKODB_SMOKE_EXPECT_DUPLICATE")
	expectDuplicate, err := strconv.ParseBool(duplicateText)
	if err != nil {
		t.Fatal("container smoke test duplicate expectation is invalid")
	}

	database, err := client.New(client.Config{
		Address: address, ServerName: "nekodb.local",
		CAFile:     os.Getenv("NEKODB_SMOKE_CA_FILE"),
		ClientCert: os.Getenv("NEKODB_SMOKE_CLIENT_CERT_FILE"),
		ClientKey:  os.Getenv("NEKODB_SMOKE_CLIENT_KEY_FILE"),
		Timeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatal("create mTLS smoke client")
	}
	defer database.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	write, err := database.Do(ctx, v1.Request{
		Version: v1.Version, RequestID: "container-smoke-write",
		Operation: "put", Namespace: "nekotori", Key: "container-smoke/value",
		Value: []byte("persistent synthetic value"), IdempotencyKey: "container-smoke-write-v1",
	})
	if err != nil || !write.OK || write.Duplicate != expectDuplicate {
		t.Fatalf("authenticated container write failed or had unexpected replay state: ok=%t duplicate=%t err=%v",
			write.OK, write.Duplicate, err)
	}

	read, err := database.Do(ctx, v1.Request{
		Version: v1.Version, RequestID: "container-smoke-read",
		Operation: "get", Namespace: "nekotori", Key: "container-smoke/value",
	})
	if err != nil || !read.OK || !read.Found || string(read.Value) != "persistent synthetic value" {
		t.Fatalf("authenticated container read did not return the synthetic value: ok=%t found=%t err=%v",
			read.OK, read.Found, err)
	}
}
