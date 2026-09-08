package main

import (
	"bufio"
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

// Free models come and go on OpenRouter (deprecated, paywalled, or just
// rate-limited); this one has held up. Override with OPENROUTER_MODEL, and
// the frontend's picker overrides per request.
const defaultFreeModel = "liquid/lfm-2.5-2.6b:free"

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

	chosen := req.Model
	if chosen == "" {
		chosen = model
	}

	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		handleStream(w, r, chosen, req.Message)
		return
	}

	var resp chatResponse
	var err error
	if openRouterKey == "" {
		resp = mockReply(req.Message)
	} else {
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

// The SSE protocol back to the gateway is deliberately thinner than OpenAI's:
// {"delta": "..."} per chunk, then one {"done": true, "tokens_used": N} (or
// {"error": "..."}). The gateway needs only tokens_used from it (to charge
// the budget) and appends its own terminal {"budget_remaining": N} event.
//
// Headers go out immediately and a single writer goroutine drains an event
// channel while emitting `: ping` comments every 10s, so a model that takes
// half a minute to produce its first token doesn't leave the connection idle
// long enough for a proxy to drop it. That means streaming responses are
// always HTTP 200 – an OpenRouter failure comes back as an {"error"} event,
// not a status code (the failure-rate check that drives the breaker demo runs
// earlier, before this).
func handleStream(w http.ResponseWriter, r *http.Request, modelID, message string) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	events := make(chan map[string]any, 16)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		// Flush headers and open the stream right away.
		_, _ = io.WriteString(w, ": open\n\n")
		flusher.Flush()

		ping := time.NewTicker(10 * time.Second)
		defer ping.Stop()
		for {
			select {
			case e, ok := <-events:
				if !ok {
					return
				}
				b, _ := json.Marshal(e)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
				flusher.Flush()
			case <-ping.C:
				_, _ = io.WriteString(w, ": ping\n\n")
				flusher.Flush()
			}
		}
	}()

	produceStream(r.Context(), modelID, message, events)
	close(events)
	<-writerDone
}

func produceStream(ctx context.Context, modelID, message string, events chan<- map[string]any) {
	if openRouterKey == "" {
		reply := fmt.Sprintf("mock reply to: %s", message)
		for _, word := range strings.Fields(reply) {
			events <- map[string]any{"delta": word + " "}
			time.Sleep(50 * time.Millisecond)
		}
		events <- map[string]any{"done": true, "tokens_used": len(message) + len(reply) + rand.Intn(20)}
		return
	}

	res, err := openRouterRequest(ctx, modelID, message, true)
	if err != nil {
		log.Printf("openrouter stream: %v", err)
		events <- map[string]any{"error": err.Error()}
		return
	}
	defer func() { _ = res.Body.Close() }()

	scanner := bufio.NewScanner(res.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)

	var tokensUsed int
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "[DONE]" {
			break
		}

		var chunk struct {
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					Reasoning string `json:"reasoning"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				TotalTokens int `json:"total_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			continue
		}
		if chunk.Usage != nil {
			tokensUsed = chunk.Usage.TotalTokens
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		// Reasoning models stream their scratchpad in `reasoning` with an empty
		// `content` until the answer proper begins; forward both so the UI can
		// show a "thinking" section instead of a stalled blank bubble.
		if d := chunk.Choices[0].Delta; d.Content != "" {
			events <- map[string]any{"delta": d.Content}
		} else if d.Reasoning != "" {
			events <- map[string]any{"reasoning": d.Reasoning}
		}
	}
	if err := scanner.Err(); err != nil {
		log.Printf("openrouter stream relay: %v", err)
		events <- map[string]any{"error": "stream interrupted: " + err.Error()}
		return
	}
	events <- map[string]any{"done": true, "tokens_used": tokensUsed}
}

// openRouterRequest sends the chat-completion request and returns the live
// response once it has a 200; any non-200 is drained and turned into an error
// carrying the provider's own message. The caller owns Body.Close on success.
func openRouterRequest(ctx context.Context, modelID, message string, stream bool) (*http.Response, error) {
	payload := map[string]any{
		"model":    modelID,
		"messages": []map[string]string{{"role": "user", "content": message}},
	}
	if stream {
		payload["stream"] = true
		payload["stream_options"] = map[string]any{"include_usage": true}
	}
	reqBody, _ := json.Marshal(payload)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://openrouter.ai/api/v1/chat/completions", bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+openRouterKey)

	res, err := httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		return nil, fmt.Errorf("%s", openRouterErrorMessage(res.StatusCode, modelID, body))
	}
	return res, nil
}

func openRouterReply(ctx context.Context, modelID, message string) (chatResponse, error) {
	res, err := openRouterRequest(ctx, modelID, message, false)
	if err != nil {
		return chatResponse{}, err
	}
	defer func() { _ = res.Body.Close() }()

	body, err := io.ReadAll(res.Body)
	if err != nil {
		return chatResponse{}, fmt.Errorf("reading response: %w", err)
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
