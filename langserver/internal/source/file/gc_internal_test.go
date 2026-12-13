package file

import (
	"runtime"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/kitagry/bqls/langserver/internal/bigquery/mock_bigquery"
	"github.com/sirupsen/logrus"
)

func TestAnalyzer_ParseFile_CollectsGarbageEveryParsesPerGC(t *testing.T) {
	bqClient := mock_bigquery.NewMockClient(gomock.NewController(t))
	bqClient.EXPECT().GetDefaultProject().Return("my-project").AnyTimes()
	a := NewAnalyzer(logrus.New(), bqClient)

	// "SELECT 1" needs no fix-up pass, so each ParseFile parses it once.
	// Other tests in the package parse too, so count from the next GC on.
	for parses.Load()%parsesPerGC != 0 {
		a.ParseFile("file:///a.sql", "SELECT 1")
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 2 * parsesPerGC {
		a.ParseFile("file:///a.sql", "SELECT 1")
	}
	runtime.ReadMemStats(&after)

	// NumForcedGC counts runtime.GC calls only, not the GCs the runtime
	// starts by itself.
	if gcs := after.NumForcedGC - before.NumForcedGC; gcs != 2 {
		t.Errorf("forced GCs during %d parses = %d, want 2", 2*parsesPerGC, gcs)
	}
}
