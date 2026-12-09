package workload

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"math/rand"
)

const numMixtureCentroids = 16

// VectorGenerator deterministically produces normalized 128-dim vectors
// from a Gaussian mixture model anchored by the experiment seed.
type VectorGenerator struct {
	seed      int64
	dim       int
	centroids [][]float32
}

// NewVectorGenerator builds a seeded Gaussian-mixture generator.
func NewVectorGenerator(seed int64, dim int) *VectorGenerator {
	rng := rand.New(rand.NewSource(seed ^ 0x52494654))
	centroids := make([][]float32, numMixtureCentroids)
	for c := 0; c < numMixtureCentroids; c++ {
		vec := make([]float32, dim)
		for i := 0; i < dim; i++ {
			vec[i] = float32(rng.NormFloat64())
		}
		normalize(vec)
		centroids[c] = vec
	}
	return &VectorGenerator{
		seed:      seed,
		dim:       dim,
		centroids: centroids,
	}
}

// VectorFor generates the unique normalized vector for (seed, pointID, rev).
// Because every revision produces a distinct vector, any read or search hit
// identifies its exact version even when payloads are omitted or inspected.
func (g *VectorGenerator) VectorFor(pointID uint64, rev uint64) []float32 {
	return VectorFor(g.seed, g.dim, pointID, rev, g.centroids)
}

// VectorFor computes a deterministic normalized vector from (seed, dim, pointID, rev).
func VectorFor(seed int64, dim int, pointID uint64, rev uint64, centroids [][]float32) []float32 {
	h := fnv.New64a()
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(seed))
	binary.LittleEndian.PutUint64(buf[8:16], pointID)
	binary.LittleEndian.PutUint64(buf[16:24], rev)
	_, _ = h.Write(buf[:])
	itemSeed := int64(h.Sum64())

	rng := rand.New(rand.NewSource(itemSeed))
	vec := make([]float32, dim)
	if len(centroids) > 0 {
		c := centroids[int(pointID)%len(centroids)]
		for i := 0; i < dim; i++ {
			vec[i] = c[i] + 0.35*float32(rng.NormFloat64())
		}
	} else {
		for i := 0; i < dim; i++ {
			vec[i] = float32(rng.NormFloat64())
		}
	}
	normalize(vec)
	return vec
}

// FixedQueries returns count deterministic normalized query vectors for R (served).
func (g *VectorGenerator) FixedQueries(count int) [][]float32 {
	rng := rand.New(rand.NewSource(g.seed ^ 0x51554552))
	queries := make([][]float32, count)
	for q := 0; q < count; q++ {
		c := g.centroids[q%len(g.centroids)]
		vec := make([]float32, g.dim)
		for i := 0; i < g.dim; i++ {
			vec[i] = c[i] + 0.40*float32(rng.NormFloat64())
		}
		normalize(vec)
		queries[q] = vec
	}
	return queries
}

func normalize(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		if len(v) > 0 {
			v[0] = 1
		}
		return
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
}
