package replica

import (
	"slices"
	"strings"
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/ltx"
)

func TestPITRBatchPlanPreservesCuts(t *testing.T) {
	m := newManager(t)
	sc := cell.Scope{Namespace: "n", Class: "__d1__", ID: "id"}
	putNativeEpochFile(t, m, sc, 1, 9, 1, 3, false)
	putNativeEpochFile(t, m, sc, 1, 0, 4, 5, false)
	putNativeEpochFile(t, m, sc, 1, 0, 6, 7, false)
	putNativeEpochFile(t, m, sc, 1, 1, 4, 7, false)
	putNativeEpochFile(t, m, sc, 1, 0, 8, 99, false)
	if err := m.AppendContinuation(t.Context(), sc, 2, ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: 8, MaxTXID: 8, WALOffset: 32}); err != nil {
		t.Fatal(err)
	}
	putNativeEpochFile(t, m, sc, 2, 0, 9, 10, false)
	putNativeEpochFile(t, m, sc, 2, 9, 1, 10, false)
	var got []uint64
	err := m.VisitPITRCuts(t.Context(), sc, 2, 3, func(raw [][]byte, cut uint64) error { got = append(got, cut); return nil })
	if err != nil || len(got) != 4 || got[0] != 5 || got[1] != 7 || got[2] != 8 || got[3] != 10 {
		t.Fatalf("cuts=%v err=%v", got, err)
	}
}

func TestPITRDetachedBaselineRequiresMatchingImage(t *testing.T) {
	for _, diverged := range []bool{false, true} {
		name := "matching"
		if diverged {
			name = "diverged"
		}
		t.Run(name, func(t *testing.T) {
			m := newManager(t)
			sc := cell.Scope{Namespace: "n", Class: "__d1__", ID: "detached"}
			putNativeEpochFile(t, m, sc, 1, 0, 1, 3, false)
			putNativeEpochFile(t, m, sc, 1, 0, 4, 4, false)
			page := make([]byte, 512)
			if diverged {
				page[100] = 44
			}
			snapshot, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 5}, []ltx.WALPage{{PageNo: 1, Data: page}})
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := m.Append(t.Context(), sc, 2, snapshot); err != nil {
				t.Fatal(err)
			}
			putNativeEpochFile(t, m, sc, 2, 0, 6, 6, false)
			var got []uint64
			err = m.VisitPITRCuts(t.Context(), sc, 2, 3, func(_ [][]byte, cut uint64) error {
				got = append(got, cut)
				return nil
			})
			if diverged {
				if err == nil || len(got) != 0 {
					t.Fatalf("published unproved history: %v, %v", got, err)
				}
				return
			}
			if err != nil || len(got) != 3 || got[0] != 4 || got[1] != 5 || got[2] != 6 {
				t.Fatalf("cuts=%v, err=%v", got, err)
			}
		})
	}
}

func TestPITRDOCoalescesContinuationWithFirstBatch(t *testing.T) {
	m := newManager(t)
	sc := cell.Scope{Namespace: "n", Class: "Counter", ID: "test"}
	predecessor := putNativeEpochFile(t, m, sc, 1, 0, 1, 4, false)
	putNativeEpochFile(t, m, sc, 1, 0, 5, 99, false)
	seed, err := ltx.EncodeNativePages(ltx.NativeHeader{
		PageSize: 512, Commit: 1, MinTXID: 5, MaxTXID: 5, WALOffset: 32,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	delta, err := ltx.EncodeNativePages(ltx.NativeHeader{
		PageSize: 512, Commit: 1, MinTXID: 6, MaxTXID: 6,
	}, []ltx.WALPage{{PageNo: 1, Data: make([]byte, 512)}})
	if err != nil {
		t.Fatal(err)
	}
	key, _, err := m.AppendBatch(t.Context(), sc, 2, [][]byte{seed, delta})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(key, "/0000000000000005-0000000000000006.ltx") {
		t.Fatalf("expected merged continuation, got %s", key)
	}
	collect := func() ([]uint64, error) {
		var got []uint64
		err := m.VisitPITRCuts(t.Context(), sc, 2, 4, func(_ [][]byte, cut uint64) error {
			got = append(got, cut)
			return nil
		})
		return got, err
	}
	got, err := collect()
	if err != nil || !slices.Equal(got, []uint64{6}) {
		t.Fatalf("cuts=%v err=%v", got, err)
	}
	putNativeEpochFile(t, m, sc, 2, 9, 1, 6, false)
	got, err = collect()
	if err != nil || !slices.Equal(got, []uint64{6}) {
		t.Fatalf("after L9 fold: cuts=%v err=%v", got, err)
	}
	if err := m.resourceObjects().Delete(t.Context(), predecessor); err != nil {
		t.Fatal(err)
	}
	got, err = collect()
	if err == nil || len(got) != 0 {
		t.Fatalf("missing predecessor accepted: cuts=%v err=%v", got, err)
	}
}

func TestPITRLaggedArchiveCrossesFoldedEpoch(t *testing.T) {
	m := newManager(t)
	sc := cell.Scope{Namespace: "review", Class: "Counter", ID: "one"}
	putNativeEpochFile(t, m, sc, 1, 0, 1, 4, false)
	putNativeEpochFile(t, m, sc, 1, 0, 5, 5, false)
	seed, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: 6, MaxTXID: 6, WALOffset: 32}, nil)
	if err != nil {
		t.Fatal(err)
	}
	write, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: 7, MaxTXID: 7}, []ltx.WALPage{{PageNo: 1, Data: make([]byte, 512)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.AppendBatch(t.Context(), sc, 2, [][]byte{seed, write}); err != nil {
		t.Fatal(err)
	}
	folded := putNativeEpochFile(t, m, sc, 2, 9, 1, 7, false)
	head, err := m.DurableWatermarkChain(t.Context(), sc, 2)
	if err != nil || head != 7 {
		t.Fatalf("online head=%d err=%v", head, err)
	}
	var cuts []uint64
	err = m.VisitPITRCuts(t.Context(), sc, 2, 4, func(_ [][]byte, cut uint64) error { cuts = append(cuts, cut); return nil })
	if err != nil || !slices.Equal(cuts, []uint64{5, 7}) {
		t.Fatalf("cuts=%v err=%v", cuts, err)
	}

	page := make([]byte, 512)
	page[0] = 1
	bad, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 7}, []ltx.WALPage{{PageNo: 1, Data: page}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.resourceObjects().Delete(t.Context(), folded); err != nil {
		t.Fatal(err)
	}
	if _, err := m.resourceObjects().ConditionalCreate(t.Context(), folded, bad); err != nil {
		t.Fatal(err)
	}
	cuts = nil
	err = m.VisitPITRCuts(t.Context(), sc, 2, 4, func(_ [][]byte, cut uint64) error { cuts = append(cuts, cut); return nil })
	if err == nil || !strings.Contains(err.Error(), "Fold proof") || len(cuts) != 0 {
		t.Fatalf("divergent Fold proof: cuts=%v err=%v", cuts, err)
	}
}
