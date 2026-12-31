package internal

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestBoundError: a long text of an error is cut at a rune, and the error matches as before.
func TestBoundError(t *testing.T) {
	require.NoError(t, BoundError(nil))
	require.Same(t, io.EOF, BoundError(io.EOF))
	got := BoundError(fmt.Errorf("%s %w", strings.Repeat("\u20ac", 1000), io.EOF))
	require.ErrorIs(t, got, io.EOF)
	require.NoError(t, errors.Unwrap(got), "an observer that prints the chain finds the whole text")
	require.Equal(t, strings.Repeat("\u20ac", 340)+"...", got.Error())
	var failed *FailedUpgrade
	require.ErrorAs(t, BoundError(fmt.Errorf("%s %w", strings.Repeat("x", 2000), &FailedUpgrade{UpgradeTimeout, io.EOF})), &failed)
	var broken *nilPanics
	require.Same(t, broken, BoundError(broken))
}
