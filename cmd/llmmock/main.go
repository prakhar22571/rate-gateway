package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

type chatRequest struct {
	Message string `json:"message"`
}

type chatResponse struct {
	Reply      string `json:"reply"`
	TokensUsed int    `json:"tokens_used"`
}

type failureRateRequest struct {
	FailureRate int `json:"failure_rate"`
}

var failureRate atomic.Int32

const addr = ":8081"

func main() {
	rate := 0
	if v := os.Getenv("FAILURE_RATE"); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed < 0 || parsed > 100 {
			log.Fatalf("invalid FAILURE_RATE %q: must be an integer 0-100", v)
		}
		rate = parsed
	}
	failureRate.Store(int32(rate))

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", handleChatCompletions)
	// The gateway's reverse proxy forwards the request path unchanged, and
	// the frontend calls the gateway at /llm, so this needs its own handler
	// registration rather than a redirect.
	mux.HandleFunc("/llm", handleChatCompletions)
	mux.HandleFunc("/v1/dev/failure-rate", handleFailureRate)

	log.Printf("llmmock listening on %s (failure rate %d%%)", addr, rate)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("HTTP server: %v", err)
	}
}

func handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req chatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	time.Sleep(time.Duration(50+rand.Intn(251)) * time.Millisecond)

	// rand.Intn(100) is 0-99, so failureRate 100 must always trip and 0 must never.
	if int32(rand.Intn(100)) < failureRate.Load() {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	reply := fmt.Sprintf("mock reply to: %s", req.Message)
	tokensUsed := len(req.Message) + len(reply) + rand.Intn(20)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(chatResponse{Reply: reply, TokensUsed: tokensUsed})
}

func handleFailureRate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req failureRateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	if req.FailureRate < 0 || req.FailureRate > 100 {
		http.Error(w, "failure_rate must be 0-100", http.StatusBadRequest)
		return
	}

	failureRate.Store(int32(req.FailureRate))
	w.WriteHeader(http.StatusNoContent)
}
