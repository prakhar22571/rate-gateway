package budget

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"rate-gateway/internal/config"
)

// KEYS[1] key, ARGV[1] capacity, ARGV[2] window in milliseconds, ARGV[3]
// spend. Redis's own key TTL drives the window rollover: a missing key means
// a fresh window, and KEEPTTL stops traffic within a window from pushing the
// rollover back.
//
// A spend larger than the balance drains it to zero instead of being
// rejected: the caller has already incurred the cost, and refusing the
// deduction would give an over-budget key unlimited service just because
// each request outsizes the dregs.
var spendScript = redis.NewScript(`
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2], "NX")
local remaining = math.max(0, tonumber(redis.call("GET", KEYS[1])) - tonumber(ARGV[3]))
redis.call("SET", KEYS[1], remaining, "KEEPTTL")
return remaining
`)

func Spend(ctx context.Context, client *redis.Client, key string, budget config.TokenBudget, tokens int) (int, error) {
	remaining, err := spendScript.Run(ctx, client, []string{key}, budget.Tokens, budget.Window.Milliseconds(), tokens).Int()
	if err != nil {
		return 0, fmt.Errorf("evaluating budget script: %w", err)
	}
	return remaining, nil
}

func Remaining(ctx context.Context, client *redis.Client, key string, budget config.TokenBudget) (int, error) {
	remaining, err := client.Get(ctx, key).Int()
	if errors.Is(err, redis.Nil) {
		return budget.Tokens, nil
	}
	if err != nil {
		return 0, fmt.Errorf("getting remaining budget: %w", err)
	}
	return remaining, nil
}
