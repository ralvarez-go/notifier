package notifier

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClampPageAppliesTheDefaultAndTheCap(t *testing.T) {
	t.Parallel()

	cases := map[string]struct{ in, want int }{
		"zero is the default":      {0, defaultPageSize},
		"negative is the default":  {-5, defaultPageSize},
		"in range is kept":         {75, 75},
		"the cap is kept":          {maxPageSize, maxPageSize},
		"above the cap is clamped": {maxPageSize + 1, maxPageSize},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := clampPage(Page{Cursor: "c", Size: tc.in})
			require.Equal(t, tc.want, got.Size)
			require.Equal(t, "c", got.Cursor)
		})
	}
}

func TestPageLimitsAreTheDocumentedOnes(t *testing.T) {
	t.Parallel()

	require.Equal(t, 50, defaultPageSize)
	require.Equal(t, 200, maxPageSize)
}
