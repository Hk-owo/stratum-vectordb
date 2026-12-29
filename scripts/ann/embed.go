//go:build ignore

// Fixture adapter. Accept document IDs from the regular embedding HTTP API.
package main

import (
	"encoding/binary"
	"encoding/json"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"time"
)

func main() {
	const dim = 25
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	if len(data) == 0 || len(data)%(dim*4) != 0 {
		log.Fatal("invalid float32 matrix")
	}
	vectors := make([][dim]float32, len(data)/(dim*4))
	for i := range vectors {
		for j := range vectors[i] {
			vectors[i][j] = math.Float32frombits(binary.LittleEndian.Uint32(data[(i*dim+j)*4:]))
		}
	}
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Chunks []struct {
				ID      string `json:"chunk_id"`
				Content string `json:"content"`
			}
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		out := make(map[string][dim]float32, len(req.Chunks))
		for _, c := range req.Chunks {
			i, err := strconv.Atoi(c.Content)
			if err != nil || i < 0 || i >= len(vectors) {
				http.Error(w, "unexpected document", 400)
				return
			}
			out[c.ID] = vectors[i]
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"vectors": out})
	})
	srv := http.Server{Addr: ":8080", ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
