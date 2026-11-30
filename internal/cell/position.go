package cell

// LTXPosition names persistent progress in a scope's existing LTX chain.
// It is not a process-local capture ticket or a follower node-log sequence.
// A returned position describes configured durability, not necessarily a
// completed bucket upload (the configured proof may be a durable upload spool).
type LTXPosition struct {
	Epoch uint64
	TXID  uint64
}
