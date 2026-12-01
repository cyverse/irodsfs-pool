package service

import (
	"testing"

	irodsclient_metrics "github.com/cyverse/go-irodsclient/irods/metrics"
	irodsfs_common_irods "github.com/cyverse/irodsfs-common/irods"
)

type metricsTestClient struct {
	irodsfs_common_irods.IRODSFSClient
	metrics *irodsclient_metrics.IRODSMetrics
}

func (c *metricsTestClient) GetMetrics() *irodsclient_metrics.IRODSMetrics {
	return c.metrics
}

func newMetricsTestServer(session *PoolSession) *PoolServer {
	return &PoolServer{sessionManager: &PoolSessionManager{
		sessions:          map[string]*PoolSession{},
		releasingSessions: map[string]*PoolSession{session.id: session},
	}}
}

// A releasing session uploads its staged data before its teardown. The bytes
// it sends meanwhile count right away, rather than all at once when the
// release ends.
func TestTotalMetricsCountAReleasingSessionLive(t *testing.T) {
	metrics := &irodsclient_metrics.IRODSMetrics{}
	session := &PoolSession{id: "releasing", fsClient: &metricsTestClient{metrics: metrics}, releasing: true}
	server := newMetricsTestServer(session)

	metrics.IncreaseBytesSent(100)
	if sent := server.GetTotalMetrics().BytesSent; sent != 100 {
		t.Fatalf("BytesSent = %d while the session uploads, want 100", sent)
	}
	metrics.IncreaseBytesSent(50)
	if sent := server.GetTotalMetrics().BytesSent; sent != 150 {
		t.Fatalf("BytesSent = %d as the upload goes on, want 150", sent)
	}
}

// Once collected at its teardown, a session is counted from the accumulated
// metrics only, and collecting it again adds nothing.
func TestCollectedSessionIsCountedOnce(t *testing.T) {
	metrics := &irodsclient_metrics.IRODSMetrics{}
	metrics.IncreaseBytesSent(100)
	session := &PoolSession{id: "releasing", fsClient: &metricsTestClient{metrics: metrics}, releasing: true}
	server := newMetricsTestServer(session)

	server.CollectSessionMetrics(session)
	server.CollectSessionMetrics(session)
	if sent := server.GetTotalMetrics().BytesSent; sent != 100 {
		t.Fatalf("BytesSent = %d after the session was collected twice, want 100", sent)
	}
}
