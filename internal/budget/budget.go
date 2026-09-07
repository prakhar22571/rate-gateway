package budget

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

var ErrExceeded = errors.New("token budget exceeded")

// KEYS[1] key, ARGV[1] capacity, ARGV[2] window in milliseconds, ARGV[3]
// spend. Same reset trick as the token bucket limiter: let Redis's own key
// TTL drive the window rollover instead of tracking a reset timestamp in
// the value. A missing key means a fresh window; KEEPTTL on every other
// spend preserves the window's remaining lifetime so traffic within a
// window can't keep pushing the rollover back.
//
// A spend larger than the balance still drains it to zero and reports
// exceeded (the caller has already incurred the cost by the time it spends);
// the next request is then rejected by the remaining<=0 pre-check. Clamping
// instead of rejecting the deduction is what stops an over-budget key from
// getting unlimited service just because each request outsizes the dregs.
const spendScript = `
local remaining = redis.call("GET", KEYS[1])
local capacity = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local spend = tonumber(ARGV[3])
local is_new = false

if remaining == false then
	remaining = capacity
	is_new = true
else
	remaining = tonumber(remaining)
end

local exceeded = spend > remaining
if exceeded then
	spend = remaining
end

remaining = remaining - spend

if is_new then
	redis.call("SET", KEYS[1], remaining, "PX", window)
else
	redis.call("SET", KEYS[1], remaining, "KEEPTTL")
end

if exceeded then
	return {0, remaining}
end
return {1, remaining}
`

type Budget struct {
	client *redis.Client
	sha    string
	tokens int
	window time.Duration
}

func New(ctx context.Context, client *redis.Client, tokens int, window time.Duration) (*Budget, error) {
	sha, err := client.ScriptLoad(ctx, spendScript).Result()
	if err != nil {
		return nil, fmt.Errorf("loading budget script: %w", err)
	}
	return &Budget{client: client, sha: sha, tokens: tokens, window: window}, nil
}

func (b *Budget) Spend(ctx context.Context, key string, tokens int) (int, error) {
	res, err := b.client.EvalSha(ctx, b.sha, []string{key}, b.tokens, b.window.Milliseconds(), tokens).Result()
	if err != nil {
		return 0, fmt.Errorf("evaluating budget script: %w", err)
	}

	vals, ok := res.([]interface{})
	if !ok || len(vals) != 2 {
		return 0, fmt.Errorf("unexpected script result: %v", res)
	}
	allowed, ok := vals[0].(int64)
	if !ok {
		return 0, fmt.Errorf("unexpected script result type %T", vals[0])
	}
	remaining, ok := vals[1].(int64)
	if !ok {
		return 0, fmt.Errorf("unexpected script result type %T", vals[1])
	}

	if allowed == 0 {
		return int(remaining), ErrExceeded
	}
	return int(remaining), nil
}

func (b *Budget) Remaining(ctx context.Context, key string) (int, error) {
	val, err := b.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return b.tokens, nil
	}
	if err != nil {
		return 0, fmt.Errorf("getting remaining budget: %w", err)
	}

	remaining, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("parsing remaining budget: %w", err)
	}
	return remaining, nil
}
