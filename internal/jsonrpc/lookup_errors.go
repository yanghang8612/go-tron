package jsonrpc

import (
	"errors"
	"strings"
)

func isPrunedHistoryError(err error) bool {
	var pruned interface{ PrunedHistory() bool }
	return errors.As(err, &pruned) && pruned.PrunedHistory()
}

func blockLookupNotFound(err error) bool {
	if err == nil || isPrunedHistoryError(err) {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "block") && strings.Contains(msg, "not found")
}
