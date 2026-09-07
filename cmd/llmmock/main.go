package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type chatRequest struct {
	Message string `json:"message"`
	Model   string `json:"model"`
}

type chatResponse struct {
	Reply      string `json:"reply"`
	TokensUsed int    `json:"tokens_used"`
}

type failureRateRequest struct {
	FailureRate int `json:"failure_rate"`
}

const addr = ":8081"

// Google's Gemma free pool on OpenRouter is frequently rate-limited; MiniMax
// M3's free tier has been consistently available. Override with OPENROUTER_MODEL.
const defaultFreeModel = "minimax/minimax-m3:free"

var (
	failureRate   atomic.Int32
	openRouterKey string
	model         string
	httpClient    = &http.Client{Timeout: 3 * time.Minute}
)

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

	openRouterKey = os.Getenv("OPENROUTER_API_KEY")
	model = os.Getenv("OPENROUTER_MODEL")
	if model == "" {
		model = defaultFreeModel
	}

	backend := "built-in mock replies"
	if openRouterKey != "" {
		backend = "OpenRouter, default model " + model
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", handleChatCompletions)
	// The gateway's reverse proxy forwards the request path unchanged, and
	// the frontend calls the gateway at /llm, so this needs its own handler
	// registration rather than a redirect.
	mux.HandleFunc("/llm", handleChatCompletions)
	// Only the model picker and failure-rate toggle are called straight from
	// the browser (a different origin); the chat path goes through the
	// gateway, which sets its own CORS headers. Wrapping /llm here too would
	// duplicate Access-Control-Allow-Origin on the proxied response.
	mux.Handle("/v1/models", withCORS(handleModels))
	mux.Handle("/v1/dev/failure-rate", withCORS(handleFailureRate))

	log.Printf("llmmock listening on %s (failure rate %d%%, backend: %s)", addr, rate, backend)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("HTTP server: %v", err)
	}
}

// A JSON POST from the browser triggers a CORS preflight, so OPTIONS has to
// be answered for the endpoints the frontend calls directly.
func withCORS(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next(w, r)
	})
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

	// rand.Intn(100) is 0-99, so failureRate 100 must always trip and 0 must
	// never. Checked before any upstream call so the circuit-breaker demo
	// doesn't burn OpenRouter quota on requests it's about to fail anyway.
	if int32(rand.Intn(100)) < failureRate.Load() {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	var resp chatResponse
	var err error
	if openRouterKey == "" {
		resp = mockReply(req.Message)
	} else {
		chosen := req.Model
		if chosen == "" {
			chosen = model
		}
		resp, err = openRouterReply(r.Context(), chosen, req.Message)
	}
	if err != nil {
		// 5xx so the gateway's circuit breaker treats a broken model backend
		// the same as any other failing upstream; the message (which model,
		// why) is forwarded so it reaches the client instead of a bare 502.
		log.Printf("openrouter chat: %v", err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func mockReply(message string) chatResponse {
	time.Sleep(time.Duration(50+rand.Intn(251)) * time.Millisecond)
	reply := fmt.Sprintf("mock reply to: %s", message)
	return chatResponse{Reply: reply, TokensUsed: len(message) + len(reply) + rand.Intn(20)}
}

func openRouterReply(ctx context.Context, modelID, message string) (chatResponse, error) {
	reqBody, _ := json.Marshal(map[string]any{
		"model":    modelID,
		"messages": []map[string]string{{"role": "user", "content": message}},
	})

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://openrouter.ai/api/v1/chat/completions", bytes.NewReader(reqBody))
	if err != nil {
		return chatResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+openRouterKey)

	res, err := httpClient.Do(httpReq)
	if err != nil {
		return chatResponse{}, err
	}
	defer func() { _ = res.Body.Close() }()

	body, err := io.ReadAll(res.Body)
	if err != nil {
		return chatResponse{}, fmt.Errorf("reading response: %w", err)
	}
	if res.StatusCode != http.StatusOK {
		return chatResponse{}, fmt.Errorf("%s", openRouterErrorMessage(res.StatusCode, modelID, body))
	}

	var parsed struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return chatResponse{}, fmt.Errorf("decoding response: %w", err)
	}
	if len(parsed.Choices) == 0 {
		return chatResponse{}, fmt.Errorf("no choices in response: %s", body)
	}

	return chatResponse{Reply: parsed.Choices[0].Message.Content, TokensUsed: parsed.Usage.TotalTokens}, nil
}

// openRouterErrorMessage digs the human-readable reason out of OpenRouter's
// error envelope; metadata.raw carries the underlying provider's message
// (e.g. "<model> is temporarily rate-limited upstream"), which is the useful part.
func openRouterErrorMessage(status int, modelID string, body []byte) string {
	var e struct {
		Error struct {
			Message  string `json:"message"`
			Metadata struct {
				Raw string `json:"raw"`
			} `json:"metadata"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &e)
	switch {
	case e.Error.Metadata.Raw != "":
		return e.Error.Metadata.Raw
	case e.Error.Message != "":
		return e.Error.Message
	default:
		return fmt.Sprintf("OpenRouter returned HTTP %d for %s", status, modelID)
	}
}

type modelInfo struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	ContextLength int    `json:"context_length"`
}

var (
	modelsMu     sync.Mutex
	modelsCache  []modelInfo
	modelsExpiry time.Time
)

func handleModels(w http.ResponseWriter, r *http.Request) {
	if openRouterKey == "" {
		writeJSON(w, map[string]any{
			"default": "mock",
			"models":  []modelInfo{{ID: "mock", Name: "Built-in mock (set OPENROUTER_API_KEY for real models)"}},
		})
		return
	}

	models, err := freeModels(r.Context())
	if err != nil {
		log.Printf("fetching models: %v", err)
		http.Error(w, "could not fetch model list", http.StatusBadGateway)
		return
	}
	writeJSON(w, map[string]any{"default": model, "models": models})
}

// freeModels returns OpenRouter's zero-cost models, cached for an hour so the
// picker doesn't hit OpenRouter on every page load.
func freeModels(ctx context.Context) ([]modelInfo, error) {
	modelsMu.Lock()
	defer modelsMu.Unlock()

	if time.Now().Before(modelsExpiry) {
		return modelsCache, nil
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://openrouter.ai/api/v1/models", nil)
	if err != nil {
		return nil, err
	}
	res, err := httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", res.StatusCode)
	}

	var parsed struct {
		Data []struct {
			ID            string `json:"id"`
			Name          string `json:"name"`
			ContextLength int    `json:"context_length"`
		} `json:"data"`
	}
	if err := json.NewDecoder(res.Body).Decode(&parsed); err != nil {
		return nil, err
	}

	// OpenRouter tags its zero-cost model variants with a ":free" id suffix.
	free := make([]modelInfo, 0)
	for _, m := range parsed.Data {
		if strings.HasSuffix(m.ID, ":free") {
			free = append(free, modelInfo{ID: m.ID, Name: m.Name, ContextLength: m.ContextLength})
		}
	}
	sort.Slice(free, func(i, j int) bool { return free[i].ID < free[j].ID })

	modelsCache = free
	modelsExpiry = time.Now().Add(time.Hour)
	return free, nil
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

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
