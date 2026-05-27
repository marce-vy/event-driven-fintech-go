package pg

import (
	"fmt"
	"strconv"
	"strings"
)

// toDecimalString converts an amount in minor units (e.g., cents) to a decimal string with 2 fractional digits.
// Example: 12345 -> "123.45"
func toDecimalString(amountMinor int64) string {
	sign := ""
	if amountMinor < 0 {
		sign = "-"
		amountMinor = -amountMinor
	}
	intPart := amountMinor / 100
	fracPart := amountMinor % 100
	return fmt.Sprintf("%s%d.%02d", sign, intPart, fracPart)
}

// parseDecimalToMinor parses a DECIMAL/NUMERIC string with up to 2 fractional digits into minor units.
// Example: "123.45" -> 12345
func parseDecimalToMinor(decimalStr string) (int64, error) {
	s := strings.TrimSpace(decimalStr)
	sign := int64(1)
	if strings.HasPrefix(s, "-") {
		sign = -1
		s = strings.TrimPrefix(s, "-")
	}
	parts := strings.SplitN(s, ".", 2)
	intPart := parts[0]
	fracPart := "0"
	if len(parts) == 2 {
		fracPart = parts[1]
	}
	if len(fracPart) > 2 {
		// round/truncate to 2 decimals; simplest is truncate here
		fracPart = fracPart[:2]
	}
	// normalize fractional to exactly 2 digits
	if len(fracPart) == 1 {
		fracPart = fracPart + "0"
	}
	if len(fracPart) == 0 {
		fracPart = "00"
	}
	combined := intPart + fracPart
	// remove leading zeros to avoid parsing issues
	combined = strings.TrimLeft(combined, "0")
	if combined == "" {
		return 0, nil
	}
	val, err := strconv.ParseInt(combined, 10, 64)
	if err != nil {
		return 0, err
	}
	return sign * val, nil
}
