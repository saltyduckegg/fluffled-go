package health

import "math/rand/v2"

func randFloat() float64 { return rand.Float64() }
func randInt(n int) int   { return rand.IntN(n) }
