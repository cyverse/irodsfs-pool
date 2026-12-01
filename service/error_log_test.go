package service

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	irodsclient_fs "github.com/cyverse/go-irodsclient/fs"
	irodsclient_types "github.com/cyverse/go-irodsclient/irods/types"
	irodsfs_common_irods "github.com/cyverse/irodsfs-common/irods"
	irodsfs_common_stagingfs "github.com/cyverse/irodsfs-common/irods/stagingfs"
	irodsfs_common_util "github.com/cyverse/irodsfs-common/util"
	"github.com/cyverse/irodsfs-pool/commons"
	"github.com/cyverse/irodsfs-pool/service/api"
	log "github.com/sirupsen/logrus"
)

type failingListIRODSFSClient struct {
	irodsfs_common_irods.IRODSFSClient
	err error
}

func (client *failingListIRODSFSClient) List(string) ([]*irodsclient_fs.Entry, error) {
	return nil, client.err
}

func TestErrorLogGroupsTheSameError(t *testing.T) {
	base := time.Date(2026, time.October, 13, 8, 0, 0, 0, time.UTC)
	var errLog errorLog
	errLog.add(errorOccurrence{time: base, operation: "List", message: "connection reset", user: "alice@z", path: "/a", detail: "stack a"})
	errLog.add(errorOccurrence{time: base.Add(time.Second), operation: "Stat", message: "connection reset", user: "alice@z", path: "/s"})
	errLog.add(errorOccurrence{time: base.Add(2 * time.Second), operation: "List", message: "connection reset", user: "bob@z", path: "/b", detail: "stack b"})
	errLog.add(errorOccurrence{time: base.Add(3 * time.Second), operation: "List", message: "connection reset", user: "alice@z", path: "/c", detail: "stack c"})

	groups, total := errLog.snapshot()
	if total != 4 {
		t.Fatalf("total = %d, want 4", total)
	}
	if len(groups) != 2 {
		t.Fatalf("kept %d groups, want 2 (the same message of another operation is its own error)", len(groups))
	}

	list := groups[0]
	if list.Operation != "List" || list.Count != 3 {
		t.Fatalf("most recent group = %#v, want List seen 3 times", list)
	}
	if !list.FirstSeen.Equal(base) || !list.LastSeen.Equal(base.Add(3*time.Second)) {
		t.Fatalf("group seen from %v to %v", list.FirstSeen, list.LastSeen)
	}
	if list.Path != "/c" || list.Detail != "stack c" || list.User != "alice@z" {
		t.Fatalf("group does not carry the latest occurrence: %#v", list)
	}
	if strings.Join(list.Users, ",") != "alice@z,bob@z" {
		t.Fatalf("users = %v, want alice@z and bob@z once each", list.Users)
	}
	if groups[1].Operation != "Stat" || groups[1].Count != 1 {
		t.Fatalf("older group = %#v", groups[1])
	}
}

func TestErrorLogDropsTheLeastRecentlySeenError(t *testing.T) {
	base := time.Date(2026, time.October, 13, 8, 0, 0, 0, time.UTC)
	var errLog errorLog
	for i := 0; i < errorLogCapacity; i++ {
		errLog.add(errorOccurrence{time: base.Add(time.Duration(i) * time.Second), operation: "List", message: fmt.Sprintf("error %d", i)})
	}
	// Seeing the oldest error again keeps it, so the next oldest goes instead.
	errLog.add(errorOccurrence{time: base.Add(time.Hour), operation: "List", message: "error 0"})
	errLog.add(errorOccurrence{time: base.Add(2 * time.Hour), operation: "List", message: "new error"})

	groups, total := errLog.snapshot()
	if total != errorLogCapacity+2 {
		t.Fatalf("total = %d, want %d", total, errorLogCapacity+2)
	}
	if len(groups) != errorLogCapacity {
		t.Fatalf("kept %d groups, want %d", len(groups), errorLogCapacity)
	}
	kept := map[string]bool{}
	for _, group := range groups {
		kept[group.Message] = true
	}
	if !kept["error 0"] || !kept["new error"] || kept["error 1"] {
		t.Fatalf("kept error 0 = %v, new error = %v, error 1 = %v; want the least recently seen, error 1, dropped",
			kept["error 0"], kept["new error"], kept["error 1"])
	}
	if groups[0].Message != "new error" || groups[1].Message != "error 0" {
		t.Fatalf("groups start with %q, %q; want the most recently seen first", groups[0].Message, groups[1].Message)
	}
}

func TestErrorLogCapsTheUsersOfAnError(t *testing.T) {
	var errLog errorLog
	for i := 0; i < errorGroupMaxUsers+3; i++ {
		errLog.add(errorOccurrence{time: time.Now(), operation: "List", message: "connection reset", user: fmt.Sprintf("user%d@z", i)})
	}

	groups, _ := errLog.snapshot()
	if len(groups[0].Users) != errorGroupMaxUsers || !groups[0].MoreUsers {
		t.Fatalf("users = %v, more = %v; want %d users and more", groups[0].Users, groups[0].MoreUsers, errorGroupMaxUsers)
	}
	if !strings.HasSuffix(formatErrorGroupUsers(groups[0]), ", …") {
		t.Fatalf("formatted users %q do not say there are more", formatErrorGroupUsers(groups[0]))
	}
}

func TestErrorOccurrenceTruncatesALongStackTrace(t *testing.T) {
	session := &PoolSession{id: "session-1"}
	err := errors.New(strings.Repeat("x", errorLogMaxDetailLength*2))

	occurrence := newErrorOccurrence(session, "List", "/zone/home", err)
	if len(occurrence.detail) > errorLogMaxDetailLength+len("\n... (truncated)") {
		t.Fatalf("detail is %d bytes, want at most %d", len(occurrence.detail), errorLogMaxDetailLength)
	}
	if !strings.HasSuffix(occurrence.detail, "(truncated)") {
		t.Fatal("truncated detail is not marked")
	}
}

func TestRequestErrorIsLoggedWithItsStackAndRecorded(t *testing.T) {
	sessionOutput := &bytes.Buffer{}
	sessionLogger := log.New()
	sessionLogger.SetOutput(sessionOutput)
	sessionLogger.SetFormatter(&irodsfs_common_util.StacktraceTextFormatter{})

	session := &PoolSession{
		id:           "session-1",
		irodsAccount: &irodsclient_types.IRODSAccount{ClientUser: "alice", ClientZone: "tempZone"},
		fsClient: &failingListIRODSFSClient{
			err: errors.Wrapf(errors.New("connection reset"), "failed to receive a response message"),
		},
		logger: sessionLogger.WithField("sessionID", "session-1"),
	}
	server := &PoolServer{
		logger: log.NewEntry(log.New()),
		sessionManager: &PoolSessionManager{
			sessions: map[string]*PoolSession{session.id: session},
		},
	}

	if _, err := server.List(context.Background(), &api.ListRequest{SessionId: session.id, Path: "/tempZone/home/alice"}); err == nil {
		t.Fatal("List succeeded, want the client error")
	}

	logged := sessionOutput.String()
	for _, expected := range []string{`msg="List failed"`, "connection reset", "--- Stack Trace ---"} {
		if !strings.Contains(logged, expected) {
			t.Fatalf("session log %q does not contain %q", logged, expected)
		}
	}

	groups, total := server.GetErrors()
	if total != 1 || len(groups) != 1 {
		t.Fatalf("recorded %d errors (%d kept), want 1", total, len(groups))
	}
	group := groups[0]
	if group.Operation != "List" || group.Count != 1 || group.Path != "/tempZone/home/alice" || group.User != "alice#tempZone" || group.SessionID != "session-1" {
		t.Fatalf("unexpected error: %#v", group)
	}
	if !strings.Contains(group.Detail, "stack trace") {
		t.Fatalf("error detail has no stack trace: %q", group.Detail)
	}
}

func TestMonitoringListsErrorsWithTheirStackTrace(t *testing.T) {
	server := &PoolServer{
		sessionManager: &PoolSessionManager{
			sessions: map[string]*PoolSession{},
		},
	}
	for i := 0; i < 2; i++ {
		server.errorLog.add(errorOccurrence{
			time:      time.Now(),
			sessionID: "session-1",
			user:      "alice#tempZone",
			operation: "List",
			path:      "/tempZone/<script>",
			message:   "failed <b>",
			detail:    "failed <b>\n(1) attached stack trace",
		})
	}

	handler := NewMonitoringHandler(server, commons.NewDefaultConfig())
	get := func(path string) (int, string) {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest("GET", path, nil))
		return recorder.Code, recorder.Body.String()
	}

	_, body := get("/monitor")
	for _, expected := range []string{
		"<h2>Errors</h2>",
		"Total: 2 since start (1 distinct errors shown)",
		"<td>2</td>",
		`onclick="location.href='/monitor/error/1'"`,
		"/tempZone/&lt;script&gt;",
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("monitoring page does not contain %q", expected)
		}
	}
	// The stack traces live on the error pages, not hidden in the main page.
	for _, unexpected := range []string{`<pre class="stack-trace">`, "modal-overlay", "showDetail"} {
		if strings.Contains(body, unexpected) {
			t.Fatalf("monitoring page still contains %q", unexpected)
		}
	}
	if strings.Contains(body, "<script>\"") || strings.Contains(body, "failed <b>") {
		t.Fatal("error content was not escaped")
	}

	code, detail := get("/monitor/error/1")
	if code != http.StatusOK {
		t.Fatalf("GET /monitor/error/1 returned %d: %s", code, detail)
	}
	for _, expected := range []string{
		`<a class="back-link" href="/monitor">`,
		"<tr><th>Count</th><td>2</td></tr>",
		"<tr><th>Session</th><td>session-1</td></tr>",
		"<tr><th>Path</th><td>/tempZone/&lt;script&gt;</td></tr>",
		`<pre class="stack-trace">failed &lt;b&gt;` + "\n(1) attached stack trace</pre>",
	} {
		if !strings.Contains(detail, expected) {
			t.Fatalf("error page does not contain %q", expected)
		}
	}
	if strings.Contains(detail, "/tempZone/<script>") || strings.Contains(detail, "failed <b>") {
		t.Fatal("error page content was not escaped")
	}
	// the error and its latest occurrence give a name the width it has in
	// every other table, instead of each sizing its columns to its content
	if count := strings.Count(detail, fieldTableStart); count != 2 {
		t.Fatalf("error page has %d tables of fields with fixed widths, want the error and its latest occurrence", count)
	}
	for _, rule := range []string{".field-table { table-layout: fixed; }", ".field-table col.field-name { width: 16.667%; }"} {
		if !strings.Contains(detail, rule) {
			t.Fatalf("error page style has no %q", rule)
		}
	}

	for _, missing := range []string{"/monitor/error/2", "/monitor/error/abc", "/monitor/error/"} {
		if code, _ := get(missing); code != http.StatusNotFound {
			t.Fatalf("GET %s returned %d, want %d", missing, code, http.StatusNotFound)
		}
	}
}

type reportedError struct {
	sessionID string
	operation string
	path      string
	err       error
}

func newErrorCapturingManager(reported *[]reportedError) *PoolSessionManager {
	manager := newFailedSessionStoreTestManager("")
	manager.onError = func(session *PoolSession, operation string, path string, err error) {
		*reported = append(*reported, reportedError{session.id, operation, path, err})
	}
	return manager
}

func TestSyncErrorHandlerReportsOnlyAnUploadItGaveUpOn(t *testing.T) {
	var reported []reportedError
	manager := newErrorCapturingManager(&reported)
	handler := manager.newSyncErrorHandler(&PoolSession{id: "session-1"})
	syncErr := errors.New("permission denied")

	for attempt := 1; attempt < irodsfs_common_stagingfs.MaxSyncFailCount; attempt++ {
		handler(&irodsfs_common_stagingfs.StagingMetadata{Path: "/zone/home/a", Action: irodsfs_common_stagingfs.ActionUpload, SyncFailCount: attempt}, syncErr)
	}
	if len(reported) != 0 {
		t.Fatalf("reported %d errors for failures the sync retries, want none", len(reported))
	}

	handler(&irodsfs_common_stagingfs.StagingMetadata{Path: "/zone/home/a", Action: irodsfs_common_stagingfs.ActionUpload, SyncFailCount: irodsfs_common_stagingfs.MaxSyncFailCount}, syncErr)
	handler(&irodsfs_common_stagingfs.StagingMetadata{Path: "/zone/home/b", OldPath: "/zone/home/a", Action: irodsfs_common_stagingfs.ActionRename, SyncFailCount: irodsfs_common_stagingfs.MaxSyncFailCount}, syncErr)

	want := []reportedError{
		{"session-1", "Background Sync (UPLOAD)", "/zone/home/a", syncErr},
		{"session-1", "Background Sync (RENAME)", "/zone/home/a -> /zone/home/b", syncErr},
	}
	if len(reported) != len(want) {
		t.Fatalf("reported %#v, want %#v", reported, want)
	}
	for i := range want {
		if reported[i] != want[i] {
			t.Fatalf("reported[%d] = %#v, want %#v", i, reported[i], want[i])
		}
	}
}

func TestFailedSessionReleaseIsReported(t *testing.T) {
	var reported []reportedError
	manager := newErrorCapturingManager(&reported)
	manager.config.dataRootPath = t.TempDir()
	manager.failedSessionDBPath = manager.config.dataRootPath + "/" + failedSessionDBDirectoryName
	session := newFailedSessionStoreTestSession("session-1")

	manager.handleSessionReleaseResult(session, nil)
	if len(reported) != 0 {
		t.Fatalf("a clean release reported %#v", reported)
	}

	releaseErr := errors.New("failed to sync all staged data")
	manager.handleSessionReleaseResult(session, releaseErr)
	if len(reported) != 1 || reported[0] != (reportedError{"session-1", "Session Release", "", releaseErr}) {
		t.Fatalf("reported %#v, want the release failure", reported)
	}

	if err := manager.closeFailedSessionStore(); err != nil {
		t.Fatalf("closeFailedSessionStore: %v", err)
	}
}

func TestSessionManagerErrorsReachTheMonitoringPage(t *testing.T) {
	server := &PoolServer{}
	manager := newFailedSessionStoreTestManager("")
	manager.onError = server.recordError

	manager.reportError(&PoolSession{id: "session-1"}, "Session Release", "", errors.New("failed to sync all staged data"))

	groups, total := server.GetErrors()
	if total != 1 || groups[0].Operation != "Session Release" || groups[0].SessionID != "session-1" {
		t.Fatalf("recorded %d errors: %#v", total, groups)
	}
}

// The usage bars of the main page give a name the width it has in every other
// table of fields.
func TestMonitoringUsageTablesShareFieldNameWidth(t *testing.T) {
	recorder := httptest.NewRecorder()
	handler := &MonitoringHandler{poolServer: &PoolServer{sessionManager: &PoolSessionManager{}}, config: commons.NewDefaultConfig()}
	handler.renderCacheInfo(recorder)
	handler.renderStagingInfo(recorder)
	if count := strings.Count(recorder.Body.String(), fieldTableStart); count != 2 {
		t.Fatalf("found %d usage tables with the shared field name width, want 2: %s", count, recorder.Body.String())
	}
}

// The staged size of a session is what is not yet in iRODS, so it shrinks as
// an upload goes. Files kept as a read cache after their upload stay on disk,
// and the size on disk is shown under it when it is larger.
func TestFormatStagedSizeShowsSizeOnDiskWhenLarger(t *testing.T) {
	if got := formatStagedSize(2048, 2048); got != formatBytes(2048) {
		t.Fatalf("formatStagedSize(2048, 2048) = %q, want only the pending size", got)
	}
	got := formatStagedSize(1024, 1024*1024)
	if !strings.HasPrefix(got, formatBytes(1024)+"<br>") || !strings.Contains(got, formatBytes(1024*1024)+" on disk") {
		t.Fatalf("formatStagedSize(1024, 1048576) = %q, want the pending size, and the size on disk under it", got)
	}
}
