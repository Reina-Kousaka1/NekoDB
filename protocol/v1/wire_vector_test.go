package v1

import (
	"bytes"
	"math"
	"testing"
	"time"
)

func TestVectorRequestFrameRoundTripAndBounds(t *testing.T) {
	request := Request{Version: Version, RequestID: "request-1", Operation: "vector-upsert", Namespace: "nekotori",
		GuildID: "123456789012345678", VectorCollection: "embeddings", VectorID: "document-1", Vector: []float32{0.25, 0.75},
		IdempotencyKey: "write-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatalf("write request: %v", err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.Operation != request.Operation || decoded.VectorCollection != request.VectorCollection ||
		decoded.VectorID != request.VectorID || len(decoded.Vector) != 2 || decoded.Vector[1] != 0.75 {
		t.Fatalf("decoded vector request=%+v err=%v", decoded, err)
	}

	for name, mutate := range map[string]func(*Request){
		"oversized dimensions": func(req *Request) { req.Vector = make([]float32, MaxVectorDimensions+1) },
		"nan":                  func(req *Request) { req.Vector[0] = float32(math.NaN()) },
		"positive infinity":    func(req *Request) { req.Vector[0] = float32(math.Inf(1)) },
		"negative infinity":    func(req *Request) { req.Vector[0] = float32(math.Inf(-1)) },
		"oversized top k":      func(req *Request) { req.Operation, req.VectorTopK = "vector-search", MaxVectorTopK+1 },
		"foreign operation":    func(req *Request) { req.Operation = "health" },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := request
			invalid.Vector = append([]float32(nil), request.Vector...)
			mutate(&invalid)
			if err := ValidateRequest(invalid); err == nil {
				t.Fatal("invalid vector request was accepted")
			}
		})
	}
}

func TestVectorResponseBoundsAndRoundTrip(t *testing.T) {
	response := Response{Version: Version, RequestID: "response-1", OK: true, VectorResults: []VectorResult{{ID: "doc-a", Score: 0.75}}}
	var frame bytes.Buffer
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatalf("write response: %v", err)
	}
	decoded, err := ReadResponse(&frame)
	if err != nil || len(decoded.VectorResults) != 1 || decoded.VectorResults[0] != response.VectorResults[0] {
		t.Fatalf("decoded vector response=%+v err=%v", decoded, err)
	}
	for name, mutate := range map[string]func(*Response){
		"oversized result count": func(value *Response) { value.VectorResults = make([]VectorResult, MaxVectorTopK+1) },
		"nan score":              func(value *Response) { value.VectorResults[0].Score = math.NaN() },
		"infinite score":         func(value *Response) { value.VectorResults[0].Score = math.Inf(1) },
		"oversized record": func(value *Response) {
			value.VectorRecord = &VectorRecord{ID: "id", Values: make([]float32, MaxVectorDimensions+1), UpdatedAt: time.Now()}
		},
	} {
		t.Run(name, func(t *testing.T) {
			invalid := response
			invalid.VectorResults = append([]VectorResult(nil), response.VectorResults...)
			mutate(&invalid)
			if ValidateResponse(invalid) {
				t.Fatal("invalid vector response was accepted")
			}
		})
	}
}
