// Command frontend runs the browser-facing reverse proxy. It only talks to
// the directory and photo store over HTTP, so pointing it at their real
// network addresses is all that is needed for a two-machine demonstration.
package main

import (
	"flag"
	"log"
	"net/http"

	"lab3/proxy"
)

func main() {
	address := flag.String("addr", "127.0.0.1:8080", "listen address for the Web front end")
	directoryAddress := flag.String("directory", "http://127.0.0.1:8081", "base URL of the directory service")
	storeAddress := flag.String("store", "http://127.0.0.1:8082", "base URL of the photo store")
	flag.Parse()

	service, err := proxy.New(*directoryAddress, *storeAddress)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("front end listening on %s (directory %s, store %s)", *address, *directoryAddress, *storeAddress)
	log.Fatal(http.ListenAndServe(*address, service.Handler()))
}
