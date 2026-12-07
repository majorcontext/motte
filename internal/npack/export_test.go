package npack

func Leftover(r *Resolver) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.capw + len(r.wait) + r.peakN - len(r.nodes) + r.peakK - len(r.wait)
}
