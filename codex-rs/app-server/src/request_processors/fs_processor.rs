use crate::error_code::internal_error;
use crate::error_code::invalid_request;
use crate::fs_watch::FsWatchManager;
use crate::outgoing_message::ConnectionId;
use crate::request_processors::upload_sftp::UploadSftpSession;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use codex_app_server_protocol::FsCopyParams;
use codex_app_server_protocol::FsCopyResponse;
use codex_app_server_protocol::FsCreateDirectoryParams;
use codex_app_server_protocol::FsCreateDirectoryResponse;
use codex_app_server_protocol::FsCreateUploadParams;
use codex_app_server_protocol::FsCreateUploadResponse;
use codex_app_server_protocol::FsGetMetadataParams;
use codex_app_server_protocol::FsGetMetadataResponse;
use codex_app_server_protocol::FsReadDirectoryEntry;
use codex_app_server_protocol::FsReadDirectoryParams;
use codex_app_server_protocol::FsReadDirectoryResponse;
use codex_app_server_protocol::FsReadFileParams;
use codex_app_server_protocol::FsReadFileResponse;
use codex_app_server_protocol::FsRemoveParams;
use codex_app_server_protocol::FsRemoveResponse;
use codex_app_server_protocol::FsUnwatchParams;
use codex_app_server_protocol::FsUnwatchResponse;
use codex_app_server_protocol::FsWatchParams;
use codex_app_server_protocol::FsWatchResponse;
use codex_app_server_protocol::FsWriteFileParams;
use codex_app_server_protocol::FsWriteFileResponse;
use codex_app_server_protocol::JSONRPCErrorError;
use codex_exec_server::CopyOptions;
use codex_exec_server::CreateDirectoryOptions;
use codex_exec_server::ExecutorFileSystem;
use codex_exec_server::RemoveOptions;
use codex_utils_absolute_path::AbsolutePathBuf;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Clone)]
pub(crate) struct FsRequestProcessor {
    file_system: Arc<dyn ExecutorFileSystem>,
    fs_watch_manager: FsWatchManager,
    codex_home: PathBuf,
    upload_paths: Arc<Mutex<HashSet<PathBuf>>>,
    upload_sftp_sessions: Arc<Mutex<HashMap<ConnectionId, Arc<Mutex<UploadSftpSession>>>>>,
}

impl FsRequestProcessor {
    pub(crate) fn new(
        file_system: Arc<dyn ExecutorFileSystem>,
        fs_watch_manager: FsWatchManager,
        codex_home: PathBuf,
    ) -> Self {
        Self {
            file_system,
            fs_watch_manager,
            codex_home,
            upload_paths: Arc::new(Mutex::new(HashSet::new())),
            upload_sftp_sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(crate) async fn connection_closed(&self, connection_id: ConnectionId) {
        self.fs_watch_manager.connection_closed(connection_id).await;
        self.upload_sftp_sessions
            .lock()
            .await
            .remove(&connection_id);
    }

    pub(crate) async fn read_file(
        &self,
        params: FsReadFileParams,
    ) -> Result<FsReadFileResponse, JSONRPCErrorError> {
        let bytes = self
            .file_system
            .read_file(&params.path, /*sandbox*/ None)
            .await
            .map_err(map_fs_error)?;
        Ok(FsReadFileResponse {
            data_base64: STANDARD.encode(bytes),
        })
    }

    pub(crate) async fn write_file(
        &self,
        params: FsWriteFileParams,
    ) -> Result<FsWriteFileResponse, JSONRPCErrorError> {
        let bytes = STANDARD.decode(params.data_base64).map_err(|err| {
            invalid_request(format!(
                "fs/writeFile requires valid base64 dataBase64: {err}"
            ))
        })?;
        self.file_system
            .write_file(&params.path, bytes, /*sandbox*/ None)
            .await
            .map_err(map_fs_error)?;
        Ok(FsWriteFileResponse {})
    }

    pub(crate) async fn create_upload(
        &self,
        params: FsCreateUploadParams,
    ) -> Result<FsCreateUploadResponse, JSONRPCErrorError> {
        let file_name = sanitize_upload_file_name(&params.file_name)?;
        let upload_dir = absolute_path(
            self.codex_home
                .join("uploads")
                .join(Uuid::now_v7().to_string()),
        )?;
        let upload_path = absolute_path(upload_dir.as_path().join(file_name))?;
        self.file_system
            .create_directory(
                &upload_dir,
                CreateDirectoryOptions { recursive: true },
                /*sandbox*/ None,
            )
            .await
            .map_err(map_fs_error)?;
        self.upload_paths
            .lock()
            .await
            .insert(upload_path.as_path().to_path_buf());
        Ok(FsCreateUploadResponse { path: upload_path })
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "SFTP packets for one connection must be processed in arrival order"
    )]
    pub(crate) async fn process_upload_sftp_bytes(
        &self,
        connection_id: ConnectionId,
        bytes: Vec<u8>,
    ) -> Result<Vec<Vec<u8>>, JSONRPCErrorError> {
        let session = {
            let mut sessions = self.upload_sftp_sessions.lock().await;
            Arc::clone(sessions.entry(connection_id).or_insert_with(|| {
                Arc::new(Mutex::new(UploadSftpSession::new(Arc::clone(
                    &self.upload_paths,
                ))))
            }))
        };
        let result = session.lock().await.process_bytes(bytes).await;
        if result.is_err() {
            self.upload_sftp_sessions
                .lock()
                .await
                .remove(&connection_id);
        }
        result
    }

    pub(crate) async fn create_directory(
        &self,
        params: FsCreateDirectoryParams,
    ) -> Result<FsCreateDirectoryResponse, JSONRPCErrorError> {
        self.file_system
            .create_directory(
                &params.path,
                CreateDirectoryOptions {
                    recursive: params.recursive.unwrap_or(true),
                },
                /*sandbox*/ None,
            )
            .await
            .map_err(map_fs_error)?;
        Ok(FsCreateDirectoryResponse {})
    }

    pub(crate) async fn get_metadata(
        &self,
        params: FsGetMetadataParams,
    ) -> Result<FsGetMetadataResponse, JSONRPCErrorError> {
        let metadata = self
            .file_system
            .get_metadata(&params.path, /*sandbox*/ None)
            .await
            .map_err(map_fs_error)?;
        Ok(FsGetMetadataResponse {
            is_directory: metadata.is_directory,
            is_file: metadata.is_file,
            is_symlink: metadata.is_symlink,
            created_at_ms: metadata.created_at_ms,
            modified_at_ms: metadata.modified_at_ms,
        })
    }

    pub(crate) async fn read_directory(
        &self,
        params: FsReadDirectoryParams,
    ) -> Result<FsReadDirectoryResponse, JSONRPCErrorError> {
        let entries = self
            .file_system
            .read_directory(&params.path, /*sandbox*/ None)
            .await
            .map_err(map_fs_error)?;
        Ok(FsReadDirectoryResponse {
            entries: entries
                .into_iter()
                .map(|entry| FsReadDirectoryEntry {
                    file_name: entry.file_name,
                    is_directory: entry.is_directory,
                    is_file: entry.is_file,
                })
                .collect(),
        })
    }

    pub(crate) async fn remove(
        &self,
        params: FsRemoveParams,
    ) -> Result<FsRemoveResponse, JSONRPCErrorError> {
        self.file_system
            .remove(
                &params.path,
                RemoveOptions {
                    recursive: params.recursive.unwrap_or(true),
                    force: params.force.unwrap_or(true),
                },
                /*sandbox*/ None,
            )
            .await
            .map_err(map_fs_error)?;
        Ok(FsRemoveResponse {})
    }

    pub(crate) async fn copy(
        &self,
        params: FsCopyParams,
    ) -> Result<FsCopyResponse, JSONRPCErrorError> {
        self.file_system
            .copy(
                &params.source_path,
                &params.destination_path,
                CopyOptions {
                    recursive: params.recursive,
                },
                /*sandbox*/ None,
            )
            .await
            .map_err(map_fs_error)?;
        Ok(FsCopyResponse {})
    }

    pub(crate) async fn watch(
        &self,
        connection_id: ConnectionId,
        params: FsWatchParams,
    ) -> Result<FsWatchResponse, JSONRPCErrorError> {
        self.fs_watch_manager.watch(connection_id, params).await
    }

    pub(crate) async fn unwatch(
        &self,
        connection_id: ConnectionId,
        params: FsUnwatchParams,
    ) -> Result<FsUnwatchResponse, JSONRPCErrorError> {
        self.fs_watch_manager.unwatch(connection_id, params).await
    }
}

fn sanitize_upload_file_name(file_name: &str) -> Result<&str, JSONRPCErrorError> {
    Path::new(file_name)
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| invalid_request("fs/createUpload requires a fileName".to_string()))
}

fn absolute_path(path: PathBuf) -> Result<AbsolutePathBuf, JSONRPCErrorError> {
    AbsolutePathBuf::try_from(path).map_err(|err| internal_error(err.to_string()))
}

fn map_fs_error(err: io::Error) -> JSONRPCErrorError {
    if err.kind() == io::ErrorKind::InvalidInput {
        invalid_request(err.to_string())
    } else {
        internal_error(err.to_string())
    }
}
