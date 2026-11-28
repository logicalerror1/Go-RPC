// Command directory runs the metadata object store. It owns its own address
// so it can be hosted on a different computer from the photo store.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"lab3/directory"
)

func main() {
	address := flag.String("addr", "127.0.0.1:8081", "listen address for the directory service")
	data := flag.String("data", "data/directory.json", "path of the durable JSON directory")
	capacity := flag.Int("cache-capacity", 256, "number of cached directory records")
	ttl := flag.Duration("cache-ttl", 5*time.Minute, "directory cache entry lifetime; 0 disables expiry")
	flag.Parse()

	service, err := directory.New(*data, *capacity, *ttl)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("directory listening on %s (data %s, cache %d entries)", *address, *data, *capacity)
	log.Fatal(http.ListenAndServe(*address, service.Handler()))
}
