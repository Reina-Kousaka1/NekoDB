// Command nekodb-healthcheck verifies local NekoDB readiness using a dedicated
// least-privilege mTLS identity supplied by the container runtime.
package main

import (
	"context"
	"os"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/client"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
)

func main() {
	if err := check(); err != nil {
		os.Exit(1)
	}
}

func check() error {
	address := os.Getenv("NEKODB_HEALTH_ADDRESS")
	serverName := os.Getenv("NEKODB_HEALTH_SERVER_NAME")
	ca := os.Getenv("NEKODB_HEALTH_CA_FILE")
	cert := os.Getenv("NEKODB_HEALTH_CLIENT_CERT_FILE")
	key := os.Getenv("NEKODB_HEALTH_CLIENT_KEY_FILE")
	if address == "" || serverName == "" || ca == "" || cert == "" || key == "" {
		return os.ErrInvalid
	}
	database, err := client.New(client.Config{Address: address, ServerName: serverName,
		CAFile: ca, ClientCert: cert, ClientKey: key, Timeout: 2 * time.Second})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	response, err := database.Do(ctx, v1.Request{Version: v1.Version, RequestID: "container-healthcheck", Operation: "readiness"})
	if err != nil {
		return err
	}
	if !response.OK || response.Stats == nil || !response.Stats.Ready {
		return os.ErrInvalid
	}
	return nil
}
