package kafka

import "encoding/json"

func eventTypeFromPayload(payload []byte) string {
	var env struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(payload, &env); err != nil {
		return ""
	}
	return env.Type
}
