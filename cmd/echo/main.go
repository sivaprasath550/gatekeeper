// Command echo is a tiny stand-in backend service. It replies with JSON
// describing the request it received, so you can see what the gateway
// forwarded (path, tier header) and which instance answered.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"time"
)

func main() {
	addr := flag.String("addr", ":9000", "listen address")
	name := flag.String("name", envOr("SERVICE_NAME", "echo"), "service name in responses")
	flag.Parse()
	host, _ := os.Hostname()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"service":     *name,
			"instance":    host,
			"method":      r.Method,
			"path":        r.URL.Path,
			"client_tier": r.Header.Get("X-Client-Tier"),
			"time":        time.Now().UTC().Format(time.RFC3339Nano),
		})
	})
	log.Printf("%s listening on %s", *name, *addr)
	log.Fatal(http.ListenAndServe(*addr, nil))
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
