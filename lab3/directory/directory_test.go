package directory

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func request(filename, store string, size int64) AllocationRequest {
	return AllocationRequest{Filename: filename, ContentType: "image/png", Size: size, Store: store}
}

func TestAllocateLookupAndPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "directory.json")
	service, err := New(path, 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	record, err := service.Allocate(request("cat.png", "http://127.0.0.1:8082", 1234))
	if err != nil {
		t.Fatal(err)
	}
	if !validID(record.ID) || record.Size != 1234 || record.Filename != "cat.png" {
		t.Fatalf("unexpected record: %+v", record)
	}
	if found, ok := service.Lookup(record.ID); !ok || found != record {
		t.Fatalf("Lookup(%q) = (%+v, %v)", record.ID, found, ok)
	}
	if _, ok := service.Lookup("../escape"); ok {
		t.Fatal("unsafe id resolved")
	}

	reloaded, err := New(path, 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	if found, ok := reloaded.Lookup(record.ID); !ok || found != record {
		t.Fatalf("reloaded Lookup(%q) = (%+v, %v)", record.ID, found, ok)
	}
}

func TestLookupUsesCacheAfterDiskRead(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "directory.json"), 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	record, err := service.Allocate(request("disk.png", "store", 10))
	if err != nil {
		t.Fatal(err)
	}

	// Allocate warms the cache; flush it to force a real disk read.
	// The flush helper lives on the shared cache, reached through Stats in
	// this package's other tests, so use a fresh service over the same file.
	second, err := New(filepath.Join(filepath.Dir(service.path), "directory.json"), 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := second.Lookup(record.ID); !ok {
		t.Fatal("first lookup on fresh service missed")
	}
	if _, ok := second.Lookup(record.ID); !ok {
		t.Fatal("second lookup missed")
	}
	_, hits, misses, entries := second.Stats()
	if hits != 1 || misses != 1 || entries != 1 {
		t.Fatalf("Stats() = hits %d misses %d entries %d, want 1/1/1", hits, misses, entries)
	}
}

func TestAllocateRejectsBadInput(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "directory.json"), 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	bad := []AllocationRequest{
		{},
		{Filename: "x", Size: -1, Store: "store"},
		{Filename: "x", Size: 1, Store: "  "},
	}
	for index, input := range bad {
		if _, err := service.Allocate(input); err == nil {
			t.Fatalf("bad request %d was accepted", index)
		}
	}
	records, _, _, _ := service.Stats()
	if records != 0 {
		t.Fatalf("records = %d, want 0", records)
	}
}

func TestHTTPAllocatorAndLookup(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "directory.json"), 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(service.Handler())
	defer server.Close()

	body, _ := json.Marshal(request("flow.png", "http://store:9000", 99))
	response, err := http.Post(server.URL+"/meta", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("POST /meta status = %s", response.Status)
	}
	var record Metadata
	if err := json.NewDecoder(response.Body).Decode(&record); err != nil {
		t.Fatal(err)
	}

	found, err := http.Get(server.URL + "/meta/" + record.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer found.Body.Close()
	if found.StatusCode != http.StatusOK {
		t.Fatalf("GET /meta/{id} status = %s", found.Status)
	}
	var resolved Metadata
	if err := json.NewDecoder(found.Body).Decode(&resolved); err != nil {
		t.Fatal(err)
	}
	if resolved != record {
		t.Fatalf("resolved = %+v, want %+v", resolved, record)
	}

	missing, err := http.Get(server.URL + "/meta/does-not-exist")
	if err != nil {
		t.Fatal(err)
	}
	defer missing.Body.Close()
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("missing lookup status = %s", missing.Status)
	}

	deleteRequest, _ := http.NewRequest(http.MethodDelete, server.URL+"/meta/"+record.ID, nil)
	deleted, err := http.DefaultClient.Do(deleteRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer deleted.Body.Close()
	if deleted.StatusCode != http.StatusOK {
		t.Fatalf("DELETE status = %s", deleted.Status)
	}
	records, _, _, entries := service.Stats()
	if records != 0 || entries != 0 {
		t.Fatalf("after delete: records %d entries %d, want 0/0", records, entries)
	}
}

func TestConcurrentAllocations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "directory.json")
	service, err := New(path, 64, 0)
	if err != nil {
		t.Fatal(err)
	}
	const count = 40
	var wait sync.WaitGroup
	issues := make(chan error, count)
	for index := 0; index < count; index++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			record, err := service.Allocate(request(fmt.Sprintf("p%d.png", index), "store", int64(index)))
			if err != nil {
				issues <- err
				return
			}
			if _, ok := service.Lookup(record.ID); !ok {
				issues <- fmt.Errorf("new id %s not found", record.ID)
			}
		}(index)
	}
	wait.Wait()
	close(issues)
	for err := range issues {
		t.Fatal(err)
	}
	records, _, _, _ := service.Stats()
	if records != count {
		t.Fatalf("records = %d, want %d", records, count)
	}
}

func TestTTLExpiresDirectoryEntry(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "directory.json"), 8, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	record, err := service.Allocate(request("short.png", "store", 1))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(35 * time.Millisecond)
	_, hitsBefore, missesBefore, _ := service.Stats()
	if _, ok := service.Lookup(record.ID); !ok {
		t.Fatal("lookup after expiry should fall back to the durable map")
	}
	_, hits, misses, _ := service.Stats()
	if hits != hitsBefore || misses != missesBefore+1 {
		t.Fatalf("expired lookup did not count as a miss: before %d/%d after %d/%d", hitsBefore, missesBefore, hits, misses)
	}
}
