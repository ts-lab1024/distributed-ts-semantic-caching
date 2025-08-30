package SemanticGraph

import (
	"github.com/bits-and-blooms/bloom/v3"
	"github.com/magiconair/properties/assert"
	"testing"
)

func TestBloomFilter(t *testing.T) {
	var filter *bloom.BloomFilter
	filter = bloom.NewWithEstimates(200, 0.01)
	filter.AddString("test")
	assert.Equal(t, filter.Test([]byte("test")), true)
}
