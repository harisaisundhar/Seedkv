// Package bugs holds the planted-bug switches. Each B<nn> constant is false
// unless the binary is built with -tags bug_b<nn>, so a normal build compiles
// every mutation away. See docs/BUGS.md for the corpus.
package bugs

// Bug describes one entry in the corpus.
type Bug struct {
	ID, Name, Source, Detector string
	// Needs lists the swarm classes the simulator must enable to reach the bug.
	Needs []string
}

// Corpus is every M1 bug, in ID order.
var Corpus = []Bug{
	{"B01", "Commit a previous term's entry by counting replicas", "Raft §5.4.2, Figure 8", "SMS, LIN", []string{"Crash", "Partition"}},
	{"B02", "Vote or term not durable before the vote reply", "Raft Figure 2", "ES", []string{"Crash"}},
	{"B03", "AppendEntries acked before the entries are durable", "Raft Figure 2", "DUR, SMS", []string{"Crash"}},
	{"B04", "ReadIndex served without confirming leadership", "Ongaro thesis §6.4", "LIN", []string{"Partition"}},
	{"B05", "Lease read with CheckQuorum off", "Ongaro thesis §6.4.1; raft-rs#141", "LIN", []string{"Partition"}},
	{"B06", "No PreVote: a rejoining node bumps the term", "Ongaro thesis ch. 9", "LIVE", []string{"Partition"}},
	{"B07", "No CheckQuorum: an isolated leader never steps down", "Cloudflare, Nov 2020", "LIVE, LIN", []string{"Partial"}},
	{"B08", "A late append truncates without a real conflict", "Raft Figure 2, AppendEntries rule 3", "LM, SMS, DUR", []string{"Delay"}},
	{"B09", "A stale reply moves match backwards", "SandTable (RaftOS)", "SMS", []string{"Dup", "Delay"}},
	{"B10", "Follower commit not bounded by the last new entry", "Raft Figure 2, AppendEntries rule 5", "SMS", []string{"Delay", "Crash"}},
	{"B11", "No session dedup: a retry applies twice", "Ongaro thesis §6.3", "EO, LIN", []string{"Loss"}},
	{"B12", "Mid-log corruption truncated as a torn tail", "Alagappan et al., FAST'18", "DUR, SMS", []string{"BitFlip"}},
	{"B13", "No directory fsync after rename or create", "Pillai et al., OSDI'14", "DUR", []string{"Crash"}},
	{"B14", "A snapshot older than the commit index is installed", "etcd-io/raft#108", "SMS, CM", []string{"SnapshotPressure", "Delay"}},
	{"B15", "Membership change before a current-term commit", "Ongaro, raft-dev 2015", "ES, SMS", []string{"Membership", "Crash", "Partition"}},
	{"B16", "fsync error retried and treated as success", "fsyncgate (PostgreSQL, 2018)", "DUR", []string{"EIO", "Crash"}},
	{"B17", "Torn record accepted: length trusted, CRC skipped", "LevelDB log format; etcd isTornEntry", "DUR, SMS", []string{"TornWrite", "Crash"}},
	{"B18", "SST and FlushedIndex made durable in separate manifest edits", "LSM flush atomicity", "DUR", []string{"Crash"}},
	{"B19", "Compaction deletes input SSTs before the manifest edit is durable", "LevelDB compaction", "DUR", []string{"Crash"}},
}

// Active returns the IDs compiled into this binary.
func Active() []string {
	on := []bool{B01, B02, B03, B04, B05, B06, B07, B08, B09, B10, B11, B12, B13, B14, B15, B16, B17, B18, B19}
	var out []string
	for i, b := range on {
		if b {
			out = append(out, Corpus[i].ID)
		}
	}
	return out
}
