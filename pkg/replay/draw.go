// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package replay

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"math/rand/v2"
	"strconv"
)

// ComputeDrawSeed derives a deterministic 32-byte PRNG seed from
// (run, sample, requestKey) using length-prefixed SHA-256 framing so distinct
// tuples cannot collide across field boundaries.
func ComputeDrawSeed(lookupContext LookupContext, requestKey string) [32]byte {
	hasher := sha256.New()
	writeLengthPrefixedString(hasher, lookupContext.RunID)
	writeLengthPrefixedString(hasher, lookupContext.SampleID)
	writeLengthPrefixedString(hasher, requestKey)
	if lookupContext.RequestIndex != 0 {
		writeLengthPrefixedString(hasher, strconv.Itoa(lookupContext.RequestIndex))
	}
	var seed [32]byte
	hasher.Sum(seed[:0])
	return seed
}

func writeLengthPrefixedString(hasher hash.Hash, value string) {
	var lengthBuffer [8]byte
	binary.BigEndian.PutUint64(lengthBuffer[:], uint64(len(value)))
	_, _ = hasher.Write(lengthBuffer[:])
	_, _ = hasher.Write([]byte(value))
}

// SelectWeightedAnswer deterministically draws one answer from answers using a
// ChaCha8 PRNG seeded by (lookupContext, requestKey). Callers must pass answers
// in a deterministic order (for example sorted by ResponseHash) with positive
// weights. Returns the selected answer and total weight.
func SelectWeightedAnswer(lookupContext LookupContext, requestKey string, answers []AnswerEntry) (AnswerEntry, int64, error) {
	if len(answers) == 0 {
		return AnswerEntry{}, 0, fmt.Errorf("cannot select from empty answer list")
	}

	var totalWeight int64
	for i, answer := range answers {
		if answer.Weight <= 0 {
			return AnswerEntry{}, 0, fmt.Errorf("answer[%d] has non-positive weight %d", i, answer.Weight)
		}
		totalWeight += answer.Weight
	}

	if len(answers) == 1 {
		return answers[0], totalWeight, nil
	}

	seed := ComputeDrawSeed(lookupContext, requestKey)
	generator := rand.New(rand.NewChaCha8(seed))
	draw := generator.Int64N(totalWeight)

	var cumulative int64
	for _, answer := range answers {
		cumulative += answer.Weight
		if draw < cumulative {
			return answer, totalWeight, nil
		}
	}
	return answers[len(answers)-1], totalWeight, nil
}
