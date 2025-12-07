package logger

import (
	"log"
	"runtime/debug"
)

// LogError logs the error message along with the stack trace.
func LogError(err error, contextMsg string) {
	if err != nil {
		log.Printf("[ERROR] %s: %v\n-- Stack Trace --\n%s\n", contextMsg, err, debug.Stack())
	}
}
