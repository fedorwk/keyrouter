package common

import (
	"context"
	"math/rand"
	"time"
)

func DefaultTimeoutContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Second*5)
}

func RetryBool(fn func() bool, retries int, backoffS time.Duration) bool {
	for range retries {
		res := fn()
		if res {
			return true
		}
		time.Sleep(time.Second * backoffS)
	}
	return false
}

const capitalLetters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"

func RandomString(length int) string {
	seededRand := rand.New(rand.NewSource(time.Now().UnixNano()))
	b := make([]byte, length)
	for i := range b {
		b[i] = capitalLetters[seededRand.Intn(len(capitalLetters))]
	}
	return string(b)
}
