package edge

import "encoding/json"

// Model ids a client may send in the top-level JSON "model" field. Only these
// exact, case-sensitive strings select a placement strategy; any other model
// id keeps the default routing.

const (
	// ModelDefault is the base model id: unchanged provider order on a node and
	// the unchanged Beijing time-share on a hub.
	ModelDefault = "deepseek-v4.1-flash"
	// ModelOpenDesign is the base id with the time-independent OpenDesign
	// priority strategy.
	ModelOpenDesign = "deepseek-v4.1-flash-opendesign"
	// ModelOpencode is the base id with the time-independent OpenCode Go
	// priority strategy.
	ModelOpencode = "deepseek-v4.1-flash-opencode"
)

// ModelStrategy is the routing strategy a request's top-level model selects.
// The values double as the placement rule names recorded in logs and
// /status.placement, so an explicit strategy names its rule in one place.
type ModelStrategy string

const (
	// ModelStrategyDefault is the unchanged default routing.
	ModelStrategyDefault ModelStrategy = ""
	// ModelStrategyOpenDesign always prefers a usable open-design account.
	ModelStrategyOpenDesign ModelStrategy = "open-design-priority"
	// ModelStrategyOpencode always prefers a usable OpenCode Go account.
	ModelStrategyOpencode ModelStrategy = "opencode-priority"
)

// ModelStrategyFor returns the strategy an exact model id selects. Unknown,
// empty or differently spelled ids keep the default.
func ModelStrategyFor(model string) ModelStrategy {
	switch model {
	case ModelOpenDesign:
		return ModelStrategyOpenDesign
	case ModelOpencode:
		return ModelStrategyOpencode
	default:
		return ModelStrategyDefault
	}
}

// requestModel reads the top-level JSON "model" field of a request body. It
// reports false for a non-object body, a missing field, or a field that is not
// a JSON string, so those bodies keep the default behavior.
func requestModel(body []byte) (string, bool) {
	if len(body) == 0 {
		return "", false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return "", false
	}
	raw, ok := obj["model"]
	if !ok {
		return "", false
	}
	var model string
	if err := json.Unmarshal(raw, &model); err != nil {
		return "", false
	}
	return model, true
}

// ModelStrategyFromBody returns the strategy a request body's top-level model
// selects. Placement points derive the strategy from the body the request
// already carries, so no client-supplied header can steer it.
func ModelStrategyFromBody(body []byte) ModelStrategy {
	model, ok := requestModel(body)
	if !ok {
		return ModelStrategyDefault
	}
	return ModelStrategyFor(model)
}

// NormalizedModel returns the model an upstream request should carry for a
// client model when the provider configures no model of its own: the base
// model for a strategy id, and the client model unchanged otherwise.
func NormalizedModel(model string) string {
	switch model {
	case ModelOpenDesign, ModelOpencode:
		return ModelDefault
	default:
		return model
	}
}
