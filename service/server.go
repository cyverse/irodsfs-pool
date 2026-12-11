package service

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	irodsclient_fs "github.com/cyverse/go-irodsclient/fs"
	irodsclient_types "github.com/cyverse/go-irodsclient/irods/types"
	irodsfs_common_irods "github.com/cyverse/irodsfs-common/irods"
	irodsfs_common_packedfs "github.com/cyverse/irodsfs-common/irods/packedfs"
	irodsfs_common_util "github.com/cyverse/irodsfs-common/util"
	"github.com/cyverse/irodsfs-pool/commons"
	"github.com/cyverse/irodsfs-pool/service/api"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type PoolServerConfig struct {
	dataRootPath                          string
	recoveryEncryptionKey                 []byte
	sessionTimeout                        time.Duration
	sessionTimeoutCheckInterval           time.Duration
	dataBlockSize                         int64
	maxDataMemCacheSize                   int64
	maxDataMemCacheBufferItems            int64
	dataMemCacheTTL                       time.Duration
	maxIOConnectionPerSession             int
	maxSyncConnectionPerSession           int
	metadataCacheTimeoutSettings          []irodsclient_fs.MetadataCacheTimeoutSetting
	startNewTransaction                   bool
	maxMetadataCacheEntriesPerSession     int64
	maxMetadataCacheSizePerSession        int64
	maxMetadataCacheBufferItemsPerSession int64
	metadataCacheTTL                      time.Duration
	stagingRootPath                       string
	maxStagingDataSize                    int64
	maxStagingDataSizePerSession          int64
	maxCacheFileSize                      int64
	stagingCacheTTL                       time.Duration
	stagingDataGracePeriod                time.Duration
	sessionCloseGracePeriod               time.Duration
	packedDirectories                     *irodsfs_common_packedfs.Config
	logRootPath                           string
	logMaxBackups                         int
	logger                                *log.Entry
}

// PoolServer is a struct for PoolServer
type AccumulatedMetrics struct {
	Stat             uint64
	List             uint64
	Search           uint64
	CollectionCreate uint64
	CollectionDelete uint64
	CollectionRename uint64
	DataObjectCreate uint64
	DataObjectOpen   uint64
	DataObjectClose  uint64
	DataObjectDelete uint64
	DataObjectRename uint64
	DataObjectUpdate uint64
	DataObjectCopy   uint64
	DataObjectRead   uint64
	DataObjectWrite  uint64
	MetadataList     uint64
	MetadataCreate   uint64
	MetadataDelete   uint64
	MetadataUpdate   uint64
	AccessList       uint64
	AccessUpdate     uint64

	BytesSent              uint64
	BytesReceived          uint64
	CacheHit               uint64
	CacheMiss              uint64
	CacheHitBytes          uint64
	CacheMissBytes         uint64
	PrefetchBytes          uint64
	RequestFailures        uint64
	ConnectionFailures     uint64
	ConnectionPoolFailures uint64
}

type PoolServer struct {
	api.UnimplementedPoolAPIServer

	config              *PoolServerConfig
	sessionManager      *PoolSessionManager
	accumulatedMetrics  AccumulatedMetrics // sum of terminated sessions' final metrics
	lastReportedMetrics AccumulatedMetrics // last total reported to Prometheus (for delta)
	metricsMutex        sync.Mutex
	errorLog            errorLog // latest errors returned by iRODS operations
	logger              *log.Entry
}

func NewPoolServer(config *PoolServerConfig) (*PoolServer, error) {
	if config == nil {
		return nil, errors.New("config is required")
	}

	var myLogger *log.Entry
	if config != nil && config.logger != nil {
		myLogger = config.logger
	} else {
		// create new logger object
		myLogger = log.StandardLogger().WithFields(log.Fields{})
	}

	sessionManager, err := NewPoolSessionManager(config)
	if err != nil {
		return nil, err
	}

	server := &PoolServer{
		config:         config,
		logger:         myLogger,
		sessionManager: sessionManager,
	}

	sessionManager.onBeforeSessionRelease = func(session *PoolSession) {
		server.CollectSessionMetrics(session)
	}
	sessionManager.onError = server.recordError

	return server, nil
}

func (server *PoolServer) Release() {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	server.logger.Info("Releasing the iRODS FUSE Pool server")
	defer server.logger.Info("Released the iRODS FUSE Pool server")

	server.sessionManager.Release()

}

func (server *PoolServer) GetSessionManager() *PoolSessionManager {
	return server.sessionManager
}

func (server *PoolServer) PrintConnectionStat() {
	server.logger.Infof("Total %d pool sessions, %d FS client instances, %d iRODS connections", server.GetPoolSessions(), server.GetIRODSFSClientInstances(), server.GetIRODSConnections())
}

func (server *PoolServer) Login(ctx context.Context, request *api.LoginRequest) (*api.LoginResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	serverLogger := server.logger.WithFields(log.Fields{
		"host":                 request.Account.IrodsHost,
		"port":                 request.Account.IrodsPort,
		"authenticationScheme": request.Account.GetIrodsAuthenticationScheme(),
		"proxyUser":            request.Account.IrodsUserName,
		"proxyZone":            request.Account.IrodsZoneName,
		"clientUser":           clientUserFromAPI(request.Account),
		"clientZone":           clientZoneFromAPI(request.Account),
	})
	serverLogger.Infof("Login request")
	defer serverLogger.Infof("Login response")

	session, err := server.sessionManager.NewSession(request.Account, request.ApplicationName)
	if err != nil {
		sessionErr := errors.Wrapf(err, "Failed to create a new session for host %q, user %q", request.Account.IrodsHost, clientUserFromAPI(request.Account))
		server.logger.Error(sessionErr)
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger := session.logger.WithFields(log.Fields{
		"host":                 request.Account.IrodsHost,
		"port":                 request.Account.IrodsPort,
		"authenticationScheme": request.Account.GetIrodsAuthenticationScheme(),
		"proxyUser":            request.Account.IrodsUserName,
		"proxyZone":            request.Account.IrodsZoneName,
		"clientUser":           clientUserFromAPI(request.Account),
		"clientZone":           clientZoneFromAPI(request.Account),
	})

	sessionLogger.Infof("Login request")
	defer sessionLogger.Infof("Login response")

	connID := ConnIDFromContext(ctx)
	if connID != "" {
		server.sessionManager.AddConnection(connID, ClientIDFromContext(ctx), session.GetID(), request.ApplicationName, request.Description)
	}

	response := &api.LoginResponse{
		SessionId: session.GetID(),
	}

	return response, nil
}

func (server *PoolServer) Logout(ctx context.Context, request *api.LogoutRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	serverLogger := server.logger.WithField("sessionID", request.SessionId)
	serverLogger.Infof("Logout request")
	defer serverLogger.Infof("Logout response")

	server.CollectPrometheusMetrics()

	session, err := server.sessionManager.GetSession(request.SessionId)
	if err != nil {
		sessionErr := errors.Wrapf(err, "failed to logout because the session for id %q is not found, ignoring...", request.SessionId)
		serverLogger.Error(sessionErr)
		return &api.Empty{}, nil
	}

	session.logger.Infof("Logout request")
	defer session.logger.Infof("Logout response")

	connID := ConnIDFromContext(ctx)
	if connID != "" {
		server.sessionManager.LogoutConnection(connID)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) LogoutAll() {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	server.logger.Info("LogoutAll - releasing all sessions")
	defer server.logger.Info("LogoutAll - released all sessions")

	server.sessionManager.ReleaseAllSessions()
}

func (server *PoolServer) KeepAlive(ctx context.Context, request *api.KeepAliveRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, err := server.sessionManager.GetSession(request.SessionId)
	if err != nil {
		sessionErr := errors.Wrapf(err, "failed to find the session for id %q", request.SessionId)
		server.logger.Debug(sessionErr)
		return nil, commons.ErrorToStatus(err)
	}

	session.logger.Debug("KeepAlive packet received")
	session.UpdateLastAccessTime()
	return &api.Empty{}, nil
}

func (server *PoolServer) getSessionAndLogger(sessionID string, fields log.Fields) (*PoolSession, *log.Entry, error) {
	session, err := server.sessionManager.GetSession(sessionID)
	if err != nil {
		server.logger.Error(err)
		return nil, nil, err
	}

	return session, session.logger.WithFields(fields), nil
}

func (server *PoolServer) GetPoolSessions() int {
	return server.sessionManager.GetTotalSessions()
}

func (server *PoolServer) GetIRODSFSClientInstances() int {
	return server.sessionManager.GetTotalIRODSFSClientInstances()
}

func (server *PoolServer) GetIRODSConnections() int {
	return server.sessionManager.GetTotalIRODSFSClientConnections()
}

func (server *PoolServer) List(ctx context.Context, request *api.ListRequest) (*api.ListResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("List request")
	defer sessionLogger.Debugf("List response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	entries, err := fsClient.List(request.Path)
	if err != nil {
		server.reportError(session, sessionLogger, "List", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	responseEntries := make([]*api.Entry, len(entries))
	for idx, entry := range entries {
		responseEntries[idx] = &api.Entry{
			Id:                entry.ID,
			Type:              string(entry.Type),
			Name:              entry.Name,
			Path:              entry.Path,
			Owner:             entry.Owner,
			Size:              entry.Size,
			DataType:          entry.DataType,
			CreateTime:        timestamppb.New(entry.CreateTime),
			ModifyTime:        timestamppb.New(entry.ModifyTime),
			AccessTime:        timestamppb.New(entry.AccessTime),
			ChecksumAlgorithm: string(entry.CheckSumAlgorithm),
			Checksum:          entry.CheckSum,
		}
	}

	return &api.ListResponse{
		Entries: responseEntries,
	}, nil
}

func (server *PoolServer) Stat(ctx context.Context, request *api.StatRequest) (*api.StatResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Stat request")
	defer sessionLogger.Debugf("Stat response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	entry, err := fsClient.Stat(request.Path)
	if err != nil {
		if !irodsclient_types.IsFileNotFoundError(err) {
			server.reportError(session, sessionLogger, "Stat", request.Path, err)
		}
		return nil, commons.ErrorToStatus(err)
	}

	responseEntry := &api.Entry{
		Id:                entry.ID,
		Type:              string(entry.Type),
		Name:              entry.Name,
		Path:              entry.Path,
		Owner:             entry.Owner,
		Size:              entry.Size,
		DataType:          entry.DataType,
		CreateTime:        timestamppb.New(entry.CreateTime),
		ModifyTime:        timestamppb.New(entry.ModifyTime),
		AccessTime:        timestamppb.New(entry.AccessTime),
		ChecksumAlgorithm: string(entry.CheckSumAlgorithm),
		Checksum:          entry.CheckSum,
	}

	return &api.StatResponse{
		Entry: responseEntry,
	}, nil
}

func (server *PoolServer) ExistsDir(ctx context.Context, request *api.ExistsDirRequest) (*api.ExistsDirResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("ExistsDir request")
	defer sessionLogger.Debugf("ExistsDir response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	exist := fsClient.ExistsDir(request.Path)
	return &api.ExistsDirResponse{
		Exist: exist,
	}, nil
}

func (server *PoolServer) ExistsFile(ctx context.Context, request *api.ExistsFileRequest) (*api.ExistsFileResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("ExistsFile request")
	defer sessionLogger.Debugf("ExistsFile response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	exist := fsClient.ExistsFile(request.Path)
	return &api.ExistsFileResponse{
		Exist: exist,
	}, nil
}

func (server *PoolServer) RemoveFile(ctx context.Context, request *api.RemoveFileRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path":  request.Path,
		"force": request.Force,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("RemoveFile request")
	defer sessionLogger.Debugf("RemoveFile response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	err = fsClient.RemoveFile(request.Path, request.Force)
	if err != nil {
		server.reportError(session, sessionLogger, "RemoveFile", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) RemoveDir(ctx context.Context, request *api.RemoveDirRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path":    request.Path,
		"recurse": request.Recurse,
		"force":   request.Force,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("RemoveDir request")
	defer sessionLogger.Debugf("RemoveDir response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	err = fsClient.RemoveDir(request.Path, request.Recurse, request.Force)
	if err != nil {
		server.reportError(session, sessionLogger, "RemoveDir", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) MakeDir(ctx context.Context, request *api.MakeDirRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path":    request.Path,
		"recurse": request.Recurse,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("MakeDir request")
	defer sessionLogger.Debugf("MakeDir response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	err = fsClient.MakeDir(request.Path, request.Recurse)
	if err != nil {
		server.reportError(session, sessionLogger, "MakeDir", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) RenameDirToDir(ctx context.Context, request *api.RenameDirToDirRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"sourcePath":      request.SourcePath,
		"destinationPath": request.DestinationPath,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("RenameDirToDir request")
	defer sessionLogger.Debugf("RenameDirToDir response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	err = fsClient.RenameDirToDir(request.SourcePath, request.DestinationPath)
	if err != nil {
		server.reportError(session, sessionLogger, "RenameDirToDir", request.SourcePath+" -> "+request.DestinationPath, err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) RenameFileToFile(ctx context.Context, request *api.RenameFileToFileRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"sourcePath":      request.SourcePath,
		"destinationPath": request.DestinationPath,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("RenameFileToFile request")
	defer sessionLogger.Debugf("RenameFileToFile response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	err = fsClient.RenameFileToFile(request.SourcePath, request.DestinationPath)
	if err != nil {
		server.reportError(session, sessionLogger, "RenameFileToFile", request.SourcePath+" -> "+request.DestinationPath, err)
		return nil, commons.ErrorToStatus(err)
	}

	// locks are keyed by path, so they have to follow the file
	server.sessionManager.GetFileLockManager().Move(request.SourcePath, request.DestinationPath)

	return &api.Empty{}, nil
}

func (server *PoolServer) CreateFile(ctx context.Context, request *api.CreateFileRequest) (*api.CreateFileResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
		"mode": request.Mode,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("CreateFile request")
	defer sessionLogger.Debugf("CreateFile response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	irodsFsFileHandle, err := fsClient.CreateFile(request.Path, request.Mode)
	if err != nil {
		server.reportError(session, sessionLogger, "CreateFile", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	poolFileHandle, err := NewPoolFileHandle(request.SessionId, ClientIDFromContext(ctx), irodsFsFileHandle, server.sessionManager.GetFileLockManager())
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to create a pool file handle")
		return nil, commons.ErrorToStatus(err)
	}

	session.AddPoolFileHandle(poolFileHandle)

	fsEntry := irodsFsFileHandle.GetEntry()

	responseEntry := &api.Entry{
		Id:                fsEntry.ID,
		Type:              string(fsEntry.Type),
		Name:              fsEntry.Name,
		Path:              fsEntry.Path,
		Owner:             fsEntry.Owner,
		Size:              fsEntry.Size,
		DataType:          fsEntry.DataType,
		CreateTime:        timestamppb.New(fsEntry.CreateTime),
		ModifyTime:        timestamppb.New(fsEntry.ModifyTime),
		AccessTime:        timestamppb.New(fsEntry.AccessTime),
		ChecksumAlgorithm: string(fsEntry.CheckSumAlgorithm),
		Checksum:          fsEntry.CheckSum,
	}

	return &api.CreateFileResponse{
		FileHandleId: irodsFsFileHandle.GetID(),
		Entry:        responseEntry,
	}, nil
}

func (server *PoolServer) OpenFile(ctx context.Context, request *api.OpenFileRequest) (*api.OpenFileResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
		"mode": request.Mode,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("OpenFile request")
	defer sessionLogger.Debugf("OpenFile response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	irodsFsFileHandle, err := fsClient.OpenFile(request.Path, request.Mode)
	if err != nil {
		server.reportError(session, sessionLogger, "OpenFile", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	poolFileHandle, err := NewPoolFileHandle(request.SessionId, ClientIDFromContext(ctx), irodsFsFileHandle, server.sessionManager.GetFileLockManager())
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to create a pool file handle")
		return nil, commons.ErrorToStatus(err)
	}

	session.AddPoolFileHandle(poolFileHandle)

	fsEntry := irodsFsFileHandle.GetEntry()

	responseEntry := &api.Entry{
		Id:                fsEntry.ID,
		Type:              string(fsEntry.Type),
		Name:              fsEntry.Name,
		Path:              fsEntry.Path,
		Owner:             fsEntry.Owner,
		Size:              fsEntry.Size,
		DataType:          fsEntry.DataType,
		CreateTime:        timestamppb.New(fsEntry.CreateTime),
		ModifyTime:        timestamppb.New(fsEntry.ModifyTime),
		AccessTime:        timestamppb.New(fsEntry.AccessTime),
		ChecksumAlgorithm: string(fsEntry.CheckSumAlgorithm),
		Checksum:          fsEntry.CheckSum,
	}

	return &api.OpenFileResponse{
		FileHandleId: irodsFsFileHandle.GetID(),
		Entry:        responseEntry,
	}, nil
}

func (server *PoolServer) CreateFileBulk(ctx context.Context, request *api.CreateFileBulkRequest) (*api.CreateFileBulkResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
		"mode": request.Mode,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("CreateFileBulk request")
	defer sessionLogger.Debugf("CreateFileBulk response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	irodsFsFileHandle, err := fsClient.CreateFileBulk(request.Path, request.Mode)
	if err != nil {
		server.reportError(session, sessionLogger, "CreateFileBulk", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	poolFileHandle, err := NewPoolFileHandle(request.SessionId, ClientIDFromContext(ctx), irodsFsFileHandle, server.sessionManager.GetFileLockManager())
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to create a pool file handle")
		return nil, commons.ErrorToStatus(err)
	}

	session.AddPoolFileHandle(poolFileHandle)

	fsEntry := irodsFsFileHandle.GetEntry()

	responseEntry := &api.Entry{
		Id:                fsEntry.ID,
		Type:              string(fsEntry.Type),
		Name:              fsEntry.Name,
		Path:              fsEntry.Path,
		Owner:             fsEntry.Owner,
		Size:              fsEntry.Size,
		DataType:          fsEntry.DataType,
		CreateTime:        timestamppb.New(fsEntry.CreateTime),
		ModifyTime:        timestamppb.New(fsEntry.ModifyTime),
		AccessTime:        timestamppb.New(fsEntry.AccessTime),
		ChecksumAlgorithm: string(fsEntry.CheckSumAlgorithm),
		Checksum:          fsEntry.CheckSum,
	}

	return &api.CreateFileBulkResponse{
		FileHandleId: irodsFsFileHandle.GetID(),
		Entry:        responseEntry,
	}, nil
}

func (server *PoolServer) OpenFileBulk(ctx context.Context, request *api.OpenFileBulkRequest) (*api.OpenFileBulkResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
		"mode": request.Mode,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("OpenFileBulk request")
	defer sessionLogger.Debugf("OpenFileBulk response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	irodsFsFileHandle, err := fsClient.OpenFileBulk(request.Path, request.Mode)
	if err != nil {
		server.reportError(session, sessionLogger, "OpenFileBulk", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	poolFileHandle, err := NewPoolFileHandle(request.SessionId, ClientIDFromContext(ctx), irodsFsFileHandle, server.sessionManager.GetFileLockManager())
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to create a pool file handle")
		return nil, commons.ErrorToStatus(err)
	}

	session.AddPoolFileHandle(poolFileHandle)

	fsEntry := irodsFsFileHandle.GetEntry()

	responseEntry := &api.Entry{
		Id:                fsEntry.ID,
		Type:              string(fsEntry.Type),
		Name:              fsEntry.Name,
		Path:              fsEntry.Path,
		Owner:             fsEntry.Owner,
		Size:              fsEntry.Size,
		DataType:          fsEntry.DataType,
		CreateTime:        timestamppb.New(fsEntry.CreateTime),
		ModifyTime:        timestamppb.New(fsEntry.ModifyTime),
		AccessTime:        timestamppb.New(fsEntry.AccessTime),
		ChecksumAlgorithm: string(fsEntry.CheckSumAlgorithm),
		Checksum:          fsEntry.CheckSum,
	}

	return &api.OpenFileBulkResponse{
		FileHandleId: irodsFsFileHandle.GetID(),
		Entry:        responseEntry,
	}, nil
}

func (server *PoolServer) TruncateFile(ctx context.Context, request *api.TruncateFileRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"path": request.Path,
		"size": request.Size,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("TruncateFile request")
	defer sessionLogger.Debugf("TruncateFile response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	err = fsClient.TruncateFile(request.Path, request.Size)
	if err != nil {
		server.reportError(session, sessionLogger, "TruncateFile", request.Path, err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) ReadAt(ctx context.Context, request *api.ReadAtRequest) (*api.ReadAtResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
		"offset":       request.Offset,
		"length":       request.Length,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("ReadAt request")
	defer sessionLogger.Debugf("ReadAt response")

	session.UpdateLastOperationTime()

	session.backgroundWg.Add(1)
	defer session.backgroundWg.Done()

	handle, err := session.GetPoolFileHandle(ClientIDFromContext(ctx), request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, commons.ErrorToStatus(err)
	}

	buffer := make([]byte, request.Length)

	readLen, err := handle.ReadAt(buffer, request.Offset)
	if err != nil && err != io.EOF {
		server.reportError(session, sessionLogger, "ReadAt", handle.GetEntryPath(), err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.ReadAtResponse{
		Data: buffer[:readLen],
	}, nil
}

func (server *PoolServer) WriteAt(ctx context.Context, request *api.WriteAtRequest) (*api.WriteAtResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
		"offset":       request.Offset,
		"length":       len(request.Data),
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("WriteAt request")
	defer sessionLogger.Debugf("WriteAt response")

	session.UpdateLastOperationTime()

	session.backgroundWg.Add(1)
	defer session.backgroundWg.Done()

	handle, err := session.GetPoolFileHandle(ClientIDFromContext(ctx), request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, commons.ErrorToStatus(err)
	}

	written, err := handle.WriteAt(request.Data, request.Offset)
	if err != nil {
		server.reportError(session, sessionLogger, "WriteAt", handle.GetEntryPath(), err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.WriteAtResponse{
		Length: int32(written),
	}, nil
}

func (server *PoolServer) GetAvailable(ctx context.Context, request *api.GetAvailableRequest) (*api.GetAvailableResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
		"offset":       request.Offset,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("GetAvailable request")
	defer sessionLogger.Debugf("GetAvailable response")

	session.UpdateLastOperationTime()

	handle, err := session.GetPoolFileHandle(ClientIDFromContext(ctx), request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, commons.ErrorToStatus(err)
	}

	available := handle.GetAvailable(request.Offset)

	return &api.GetAvailableResponse{
		Available: available,
	}, nil
}

func (server *PoolServer) Truncate(ctx context.Context, request *api.TruncateRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
		"size":         request.Size,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Truncate request")
	defer sessionLogger.Debugf("Truncate response")

	session.UpdateLastOperationTime()

	handle, err := session.GetPoolFileHandle(ClientIDFromContext(ctx), request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, commons.ErrorToStatus(err)
	}

	err = handle.Truncate(request.Size)
	if err != nil {
		server.reportError(session, sessionLogger, "Truncate", handle.GetEntryPath(), err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) Flush(ctx context.Context, request *api.FlushRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Flush request")
	defer sessionLogger.Debugf("Flush response")

	session.UpdateLastOperationTime()

	handle, err := session.GetPoolFileHandle(ClientIDFromContext(ctx), request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, commons.ErrorToStatus(err)
	}

	err = handle.Flush()
	if err != nil {
		server.reportError(session, sessionLogger, "Flush", handle.GetEntryPath(), err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) Close(ctx context.Context, request *api.CloseRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Close request")
	defer sessionLogger.Debugf("Close response")

	session.UpdateLastOperationTime()

	handle, err := session.GetPoolFileHandle(ClientIDFromContext(ctx), request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, commons.ErrorToStatus(err)
	}

	session.RemovePoolFileHandle(request.FileHandleId)

	err = handle.Release()
	if err != nil {
		server.reportError(session, sessionLogger, "Close", handle.GetEntryPath(), err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

// toFileLock converts a lock in the wire format to the one the lock manager
// takes. The session and the file handle are filled in by PoolFileHandle.
func toFileLock(lock *api.FileLock, owner uint64, flock bool) (*irodsfs_common_irods.FileLock, error) {
	if lock == nil {
		return nil, errors.New("lock is required")
	}

	var lockType irodsfs_common_irods.FileLockType
	switch lock.Type {
	case uint32(irodsfs_common_irods.FileLockTypeRead):
		lockType = irodsfs_common_irods.FileLockTypeRead
	case uint32(irodsfs_common_irods.FileLockTypeWrite):
		lockType = irodsfs_common_irods.FileLockTypeWrite
	case uint32(irodsfs_common_irods.FileLockTypeUnlock):
		lockType = irodsfs_common_irods.FileLockTypeUnlock
	default:
		return nil, errors.Errorf("unknown file lock type %d", lock.Type)
	}

	return &irodsfs_common_irods.FileLock{
		Type: lockType,
		Owner: irodsfs_common_irods.FileLockOwner{
			Owner: owner,
			Flock: flock,
		},
		Pid:   lock.Pid,
		Start: lock.Start,
		End:   lock.End,
	}, nil
}

// toAPIFileLock converts a lock held by the manager to the wire format
func toAPIFileLock(lock *irodsfs_common_irods.FileLock) *api.FileLock {
	return &api.FileLock{
		Type:  uint32(lock.Type),
		Start: lock.Start,
		End:   lock.End,
		Pid:   lock.Pid,
	}
}

func (server *PoolServer) Getlk(ctx context.Context, request *api.GetlkRequest) (*api.GetlkResponse, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Getlk request")
	defer sessionLogger.Debugf("Getlk response")

	session.UpdateLastOperationTime()

	handle, err := session.GetPoolFileHandle(ClientIDFromContext(ctx), request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, commons.ErrorToStatus(err)
	}

	lock, err := toFileLock(request.Lock, request.Owner, request.Flock)
	if err != nil {
		sessionLogger.WithError(err).Error("Invalid file lock request")
		return nil, commons.ErrorToStatus(err)
	}

	conflict, err := handle.Getlk(CallerIDFromContext(ctx), lock)
	if err != nil {
		sessionLogger.WithError(err).Error("Getlk failed")
		return nil, commons.ErrorToStatus(err)
	}

	if conflict == nil {
		return &api.GetlkResponse{Conflict: false}, nil
	}

	return &api.GetlkResponse{
		Conflict: true,
		Lock:     toAPIFileLock(conflict),
	}, nil
}

func (server *PoolServer) Setlk(ctx context.Context, request *api.SetlkRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	handle, lock, sessionLogger, err := server.getFileLockRequest(ClientIDFromContext(ctx), request)
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Setlk request")
	defer sessionLogger.Debugf("Setlk response")

	if err := handle.Setlk(CallerIDFromContext(ctx), lock); err != nil {
		// a conflict is an ordinary answer to a non-blocking lock request, the
		// client turns it into EAGAIN
		sessionLogger.Debugf("Setlk denied: %v", err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) Setlkw(ctx context.Context, request *api.SetlkRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	handle, lock, sessionLogger, err := server.getFileLockRequest(ClientIDFromContext(ctx), request)
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Setlkw request")
	defer sessionLogger.Debugf("Setlkw response")

	// the call context ends the wait when the client cancels the request or
	// the connection goes away
	if err := handle.Setlkw(ctx, CallerIDFromContext(ctx), lock); err != nil {
		sessionLogger.Debugf("Setlkw gave up: %v", err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

// getFileLockRequest resolves the handle and the lock a Setlk/Setlkw request
// asks for
func (server *PoolServer) getFileLockRequest(callerID string, request *api.SetlkRequest) (*PoolFileHandle, *irodsfs_common_irods.FileLock, *log.Entry, error) {
	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"fileHandleID": request.FileHandleId,
	})
	if err != nil {
		return nil, nil, server.logger, err
	}

	session.UpdateLastOperationTime()

	handle, err := session.GetPoolFileHandle(callerID, request.FileHandleId)
	if err != nil {
		sessionLogger.WithError(err).Error("Failed to find the file handle")
		return nil, nil, sessionLogger, err
	}

	lock, err := toFileLock(request.Lock, request.Owner, request.Flock)
	if err != nil {
		sessionLogger.WithError(err).Error("Invalid file lock request")
		return nil, nil, sessionLogger, err
	}

	return handle, lock, sessionLogger, nil
}

func (server *PoolServer) ReadStream(request *api.ReadStreamRequest, stream api.PoolAPI_ReadStreamServer) error {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"irodsPath": request.IrodsPath,
		"blockSize": request.BlockSize,
		"numBlocks": request.NumBlocks,
	})
	if err != nil {
		return commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("ReadStream request")
	defer sessionLogger.Debugf("ReadStream response")

	session.UpdateLastOperationTime()

	session.backgroundWg.Add(1)
	defer session.backgroundWg.Done()

	client, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return commons.ErrorToStatus(err)
	}
	defer releaseClient()

	blockSize := int(request.BlockSize)
	if blockSize <= 0 {
		blockSize = int(server.config.dataBlockSize)
	}

	numBlocks := int(request.NumBlocks)
	if numBlocks <= 0 {
		numBlocks = 3
	}

	blockReadyCallback := func(data []byte, offset int64) error {
		return stream.Send(&api.ReadStreamResponse{
			Data:   data,
			Offset: offset,
		})
	}

	err = client.DownloadFileWithCallback(request.IrodsPath, blockSize, numBlocks, blockReadyCallback, nil)
	if err != nil {
		server.reportError(session, sessionLogger, "ReadStream", request.IrodsPath, err)
		return commons.ErrorToStatus(err)
	}

	return nil
}

func (server *PoolServer) ReadStreamParallel(request *api.ReadStreamParallelRequest, stream api.PoolAPI_ReadStreamParallelServer) error {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"irodsPath": request.IrodsPath,
		"blockSize": request.BlockSize,
		"numBlocks": request.NumBlocks,
		"taskNum":   request.TaskNum,
	})
	if err != nil {
		return commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("ReadStreamParallel request")
	defer sessionLogger.Debugf("ReadStreamParallel response")

	session.UpdateLastOperationTime()

	session.backgroundWg.Add(1)
	defer session.backgroundWg.Done()

	client, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return commons.ErrorToStatus(err)
	}
	defer releaseClient()

	blockSize := int(request.BlockSize)
	if blockSize <= 0 {
		blockSize = int(server.config.dataBlockSize)
	}

	taskNum := int(request.TaskNum)
	if taskNum <= 0 {
		taskNum = 4
	}

	numBlocks := int(request.NumBlocks)
	if numBlocks <= 0 {
		numBlocks = taskNum * 3
	}

	blockReadyCallback := func(data []byte, offset int64) error {
		return stream.Send(&api.ReadStreamParallelResponse{
			Data:   data,
			Offset: offset,
		})
	}

	err = client.DownloadFileParallelWithCallback(request.IrodsPath, blockSize, numBlocks, blockReadyCallback, taskNum, nil)
	if err != nil {
		server.reportError(session, sessionLogger, "ReadStreamParallel", request.IrodsPath, err)
		return commons.ErrorToStatus(err)
	}

	return nil
}

func (server *PoolServer) WriteStream(stream api.PoolAPI_WriteStreamServer) error {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	request, err := stream.Recv()
	if err == io.EOF {
		return status.Error(codes.InvalidArgument, "write stream header is required")
	}
	if err != nil {
		return err
	}

	header := request.GetHeader()
	if header == nil {
		return status.Error(codes.InvalidArgument, "first write stream message must be a header")
	}

	session, sessionLogger, err := server.getSessionAndLogger(header.SessionId, log.Fields{
		"irodsPath": header.IrodsPath,
	})
	if err != nil {
		return commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("WriteStream request")
	defer sessionLogger.Debugf("WriteStream response")

	session.UpdateLastOperationTime()

	session.backgroundWg.Add(1)
	defer session.backgroundWg.Done()

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return commons.ErrorToStatus(err)
	}
	defer releaseClient()
	handle, err := fsClient.CreateFileBulk(header.IrodsPath, string(irodsclient_types.FileOpenModeWriteOnly))
	if err != nil {
		server.reportError(session, sessionLogger, "WriteStream", header.IrodsPath, err)
		return commons.ErrorToStatus(err)
	}
	defer func() {
		if handle != nil {
			if closeErr := handle.Close(); closeErr != nil {
				sessionLogger.Error(closeErr)
			}
		}
	}()

	var totalWritten int64

	for {
		request, err = stream.Recv()
		if err == io.EOF {
			closeErr := handle.Close()
			handle = nil
			if closeErr != nil {
				sessionLogger.Error(closeErr)
				return commons.ErrorToStatus(closeErr)
			}

			return stream.SendAndClose(&api.WriteStreamResponse{
				Written: totalWritten,
			})
		}
		if err != nil {
			return err
		}

		block := request.GetBlock()
		if block == nil {
			if request.GetHeader() != nil {
				return status.Error(codes.InvalidArgument, "write stream header may only be sent once")
			}
			return status.Error(codes.InvalidArgument, "write stream block is required")
		}

		written, err := handle.WriteAt(block.Data, block.Offset)
		if err != nil {
			server.reportError(session, sessionLogger, "WriteStream", header.IrodsPath, err)
			return commons.ErrorToStatus(err)
		}

		totalWritten += int64(written)
	}
}

func (server *PoolServer) CacheFile(ctx context.Context, request *api.CacheFileRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, log.Fields{
		"irodsPath": request.IrodsPath,
		"async":     request.Async,
	})
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("CacheFile request")
	defer sessionLogger.Debugf("CacheFile response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	session.UpdateLastOperationTime()

	if request.Async {
		// The goroutine outlives this request, so it is the one that gives the
		// client back.
		session.backgroundWg.Add(1)
		go func() {
			defer session.backgroundWg.Done()
			defer releaseClient()
			err := fsClient.CacheFile(request.IrodsPath, nil)
			if err != nil {
				server.reportError(session, sessionLogger, "async CacheFile", request.IrodsPath, err)
			}
		}()
		return &api.Empty{}, nil
	}
	defer releaseClient()

	session.backgroundWg.Add(1)
	defer session.backgroundWg.Done()

	err = fsClient.CacheFile(request.IrodsPath, nil)
	if err != nil {
		server.reportError(session, sessionLogger, "CacheFile", request.IrodsPath, err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}

func (server *PoolServer) Sync(ctx context.Context, request *api.SyncRequest) (*api.Empty, error) {
	defer irodsfs_common_util.StackTraceFromPanic(server.logger)

	session, sessionLogger, err := server.getSessionAndLogger(request.SessionId, nil)
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}

	sessionLogger.Debugf("Sync request")
	defer sessionLogger.Debugf("Sync response")

	fsClient, releaseClient, err := session.AcquireIRODSFSClient()
	if err != nil {
		return nil, commons.ErrorToStatus(err)
	}
	defer releaseClient()

	session.UpdateLastOperationTime()

	err = fsClient.Sync()
	if err != nil {
		server.reportError(session, sessionLogger, "Sync", "", err)
		return nil, commons.ErrorToStatus(err)
	}

	return &api.Empty{}, nil
}
