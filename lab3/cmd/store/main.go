// Command store runs the photo object store. In the documented deployment it
// is the Computer B service: its files and cache stay on this machine while
// the front end reaches it over the network.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"lab3/store"
)

func main() {
	address := flag.String("addr", "127.0.0.1:8082", "listen address for the photo store")
	folder := flag.String("dir", "data/photos", "folder holding the image files")
	capacity := flag.Int("cache-capacity", 64, "number of cached photos")
	ttl := flag.Duration("cache-ttl", 5*time.Minute, "photo cache entry lifetime; 0 disables expiry")
	flag.Parse()

	service, err := store.New(*folder, *capacity, *ttl)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("photo store listening on %s (files %s, cache %d photos)", *address, *folder, *capacity)
	log.Fatal(http.ListenAndServe(*address, service.Handler()))
}
