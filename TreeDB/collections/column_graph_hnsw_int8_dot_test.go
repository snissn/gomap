package collections

import (
	"fmt"
	"math"
	"testing"
)

func TestHNSWInt8NodeDistanceDotInt8Parity(t *testing.T) {
	t.Parallel()

	for _, dims := range []int{15, 16, 64, 100, 300, 384, 768, 1000, 1536} {
		t.Run(fmt.Sprintf("dims=%d", dims), func(t *testing.T) {
			leftVec := make([]float32, dims)
			rightVec := make([]float32, dims)
			for i := 0; i < dims; i++ {
				leftVec[i] = float32(math.Sin(float64(i)*0.17+0.3)) * 2.5
				rightVec[i] = float32(math.Cos(float64(i)*0.23-0.7)) * 1.75
			}
			leftQ, leftScale := quantizeVectorIndexInt8(leftVec)
			rightQ, rightScale := quantizeVectorIndexInt8(rightVec)

			leftNode := &vectorIndexNode{quantized: leftQ, quantScale: leftScale}
			rightNode := &vectorIndexNode{quantized: rightQ, quantScale: rightScale}
			leftNode.cacheVectorNorms()
			rightNode.cacheVectorNorms()

			var refDot float64
			for i := 0; i < dims; i++ {
				refDot += float64(leftNode.vectorValueAt(i)) * float64(rightNode.vectorValueAt(i))
			}

			gotCosine, err := vectorDistanceBetweenStoredNodes(leftNode, rightNode, VectorMetricCosine)
			if err != nil {
				t.Fatalf("VectorMetricCosine err=%v", err)
			}
			wantCosine := float32(1 - refDot/(math.Sqrt(leftNode.cachedNormSquared())*math.Sqrt(rightNode.cachedNormSquared())))
			if diff := math.Abs(float64(gotCosine - wantCosine)); diff > 1e-5 {
				t.Fatalf("cosine dims=%d got=%v want=%v diff=%v", dims, gotCosine, wantCosine, diff)
			}

			gotIP, err := vectorDistanceBetweenStoredNodes(leftNode, rightNode, VectorMetricInnerProduct)
			if err != nil {
				t.Fatalf("VectorMetricInnerProduct err=%v", err)
			}
			wantIP := float32(-refDot)
			if diff := math.Abs(float64(gotIP - wantIP)); diff > 1e-3*math.Max(1, math.Abs(float64(wantIP))) {
				t.Fatalf("inner_product dims=%d got=%v want=%v diff=%v", dims, gotIP, wantIP, diff)
			}
		})
	}
}
