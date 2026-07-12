package domain

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"regexp"
)

// Tracking numbers look like CF7K2M9PQ4R1: the "CF" carrier prefix plus 10
// characters from an alphabet without I and O (unreadable on thermal labels).
// 32^10 ≈ 1.1e15 values; uniqueness is still enforced by the DB constraint.
const (
	trackingNumberPrefix = "CF"
	trackingNumberLen    = 10
	trackingAlphabet     = "0123456789ABCDEFGHJKLMNPQRSTUVWXYZ"
)

var trackingNumberRe = regexp.MustCompile(`^CF[0-9A-HJ-NP-Z]{10}$`)

// NewTrackingNumber generates a new public shipment identifier using
// crypto/rand — tracking numbers are guessable-by-design identifiers, but
// there is no reason to make enumeration easy.
func NewTrackingNumber() (string, error) {
	buf := make([]byte, 0, len(trackingNumberPrefix)+trackingNumberLen)
	buf = append(buf, trackingNumberPrefix...)
	alphabetLen := big.NewInt(int64(len(trackingAlphabet)))
	for range trackingNumberLen {
		n, err := rand.Int(rand.Reader, alphabetLen)
		if err != nil {
			return "", fmt.Errorf("generating tracking number: %w", err)
		}
		buf = append(buf, trackingAlphabet[n.Int64()])
	}
	return string(buf), nil
}

// ValidateTrackingNumber checks the public identifier format.
func ValidateTrackingNumber(v string) error {
	if !trackingNumberRe.MatchString(v) {
		return fmt.Errorf("must match %s", trackingNumberRe.String())
	}
	return nil
}
