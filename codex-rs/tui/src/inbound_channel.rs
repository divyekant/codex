use std::fmt;
use std::fs;
use std::io;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Write;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;

use crate::app_event::AppEvent;
use crate::app_event_sender::AppEventSender;
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InboundMessage {
    pub(crate) text: String,
    pub(crate) source: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InboundMessageError {
    InvalidJson(String),
    EmptyText,
}

impl fmt::Display for InboundMessageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InboundMessageError::InvalidJson(err) => write!(f, "invalid JSON: {err}"),
            InboundMessageError::EmptyText => write!(f, "text must not be empty"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum InboundChannelError {
    #[error("socket path exists and is not a Unix socket: {0}")]
    ExistingPathIsNotSocket(PathBuf),

    #[error("failed to remove stale socket {path}: {source}")]
    RemoveStaleSocket { path: PathBuf, source: io::Error },

    #[error("failed to bind Unix socket {path}: {source}")]
    Bind { path: PathBuf, source: io::Error },

    #[error("failed to configure Unix socket {path}: {source}")]
    Configure { path: PathBuf, source: io::Error },
}

pub(crate) struct InboundChannelGuard {
    path: PathBuf,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for InboundChannelGuard {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = UnixStream::connect(&self.path);
        if let Some(handle) = self.handle.take()
            && handle.thread().id() != thread::current().id()
        {
            let _ = handle.join();
        }
        if let Ok(metadata) = fs::symlink_metadata(&self.path)
            && metadata.file_type().is_socket()
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireInboundMessage {
    text: String,
    source: Option<String>,
}

pub(crate) fn parse_inbound_message(line: &str) -> Result<InboundMessage, InboundMessageError> {
    let wire: WireInboundMessage = serde_json::from_str(line)
        .map_err(|err| InboundMessageError::InvalidJson(err.to_string()))?;
    if wire.text.trim().is_empty() {
        return Err(InboundMessageError::EmptyText);
    }

    let source = wire
        .source
        .map(|source| source.trim().to_string())
        .filter(|source| !source.is_empty());

    Ok(InboundMessage {
        text: wire.text,
        source,
    })
}

pub(crate) fn start_unix_socket_listener(
    path: PathBuf,
    app_event_tx: AppEventSender,
) -> Result<InboundChannelGuard, InboundChannelError> {
    prepare_socket_path(&path)?;
    let listener = UnixListener::bind(&path).map_err(|source| InboundChannelError::Bind {
        path: path.clone(),
        source,
    })?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).map_err(|source| {
        InboundChannelError::Configure {
            path: path.clone(),
            source,
        }
    })?;
    listener
        .set_nonblocking(true)
        .map_err(|source| InboundChannelError::Configure {
            path: path.clone(),
            source,
        })?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let thread_shutdown = Arc::clone(&shutdown);
    let handle = thread::spawn(move || run_listener(listener, app_event_tx, thread_shutdown));

    Ok(InboundChannelGuard {
        path,
        shutdown,
        handle: Some(handle),
    })
}

fn prepare_socket_path(path: &Path) -> Result<(), InboundChannelError> {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return Ok(());
    };
    if !metadata.file_type().is_socket() {
        return Err(InboundChannelError::ExistingPathIsNotSocket(
            path.to_path_buf(),
        ));
    }
    fs::remove_file(path).map_err(|source| InboundChannelError::RemoveStaleSocket {
        path: path.to_path_buf(),
        source,
    })
}

fn run_listener(listener: UnixListener, app_event_tx: AppEventSender, shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                let tx = app_event_tx.clone();
                thread::spawn(move || handle_stream(stream, tx));
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(25));
            }
            Err(err) => {
                tracing::warn!("inbound channel accept failed: {err}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

fn handle_stream(stream: UnixStream, app_event_tx: AppEventSender) {
    let reader_stream = match stream.try_clone() {
        Ok(stream) => stream,
        Err(err) => {
            tracing::warn!("failed to clone inbound channel stream: {err}");
            return;
        }
    };
    let mut reader = BufReader::new(reader_stream);
    let mut writer = stream;

    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => return,
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                write_response(&mut writer, handle_line(trimmed, &app_event_tx));
            }
            Err(err) => {
                tracing::warn!("failed to read inbound channel message: {err}");
                return;
            }
        }
    }
}

fn handle_line(line: &str, app_event_tx: &AppEventSender) -> Result<(), InboundMessageError> {
    let message = parse_inbound_message(line)?;
    app_event_tx.send(AppEvent::SubmitExternalUserMessage {
        text: message.text,
        source: message.source,
    });
    Ok(())
}

fn write_response(writer: &mut UnixStream, result: Result<(), InboundMessageError>) {
    let response = match result {
        Ok(()) => json!({ "ok": true }),
        Err(err) => json!({ "ok": false, "error": err.to_string() }),
    };
    if let Err(err) = writeln!(writer, "{response}") {
        tracing::warn!("failed to write inbound channel response: {err}");
        return;
    }
    if let Err(err) = writer.flush() {
        tracing::warn!("failed to flush inbound channel response: {err}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_event::AppEvent;
    use crate::app_event_sender::AppEventSender;
    use std::time::Instant;
    use tokio::sync::mpsc::error::TryRecvError;

    #[test]
    fn parse_inbound_message_accepts_text_and_source() {
        let message = parse_inbound_message(r#"{"text":"hello","source":"local-client"}"#)
            .expect("valid message should parse");

        assert_eq!(
            message,
            InboundMessage {
                text: "hello".to_string(),
                source: Some("local-client".to_string()),
            }
        );
    }

    #[test]
    fn parse_inbound_message_rejects_empty_text() {
        let err = parse_inbound_message(r#"{"text":"   ","source":"local-client"}"#)
            .expect_err("blank text should be rejected");

        assert!(matches!(err, InboundMessageError::EmptyText));
    }

    #[test]
    fn listener_refuses_to_replace_non_socket_path() {
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let socket_path = temp_dir.path().join("inbound.sock");
        fs::write(&socket_path, "not a socket").expect("write file");
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();

        let err = match start_unix_socket_listener(socket_path.clone(), AppEventSender::new(tx)) {
            Ok(_) => panic!("regular file should not be replaced"),
            Err(err) => err,
        };

        assert!(
            matches!(err, InboundChannelError::ExistingPathIsNotSocket(path) if path == socket_path)
        );
        assert_eq!(
            fs::read_to_string(&socket_path).expect("original file should remain"),
            "not a socket"
        );
    }

    #[test]
    fn listener_creates_private_socket() {
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let socket_path = temp_dir.path().join("inbound.sock");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let _guard = start_unix_socket_listener(socket_path.clone(), AppEventSender::new(tx))
            .expect("listener should start");

        wait_for(|| socket_path.exists(), "socket file should exist");

        let mode = fs::metadata(&socket_path)
            .expect("socket metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    }

    #[test]
    fn handle_stream_forwards_valid_messages_as_app_events() {
        let (mut client, server) = UnixStream::pair().expect("create stream pair");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let handle = thread::spawn(move || handle_stream(server, AppEventSender::new(tx)));

        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("set timeout");
        writeln!(
            client,
            r#"{{"text":"hello from local client","source":"local-client"}}"#
        )
        .expect("write request");

        let mut response = String::new();
        let mut reader = BufReader::new(client);
        reader
            .read_line(&mut response)
            .expect("read response from socket");
        assert_eq!(response.trim(), r#"{"ok":true}"#);

        let event = wait_for_event(&mut rx);
        assert!(matches!(
            event,
            AppEvent::SubmitExternalUserMessage {
                text,
                source
            } if text == "hello from local client"
                && source.as_deref() == Some("local-client")
        ));

        drop(reader);
        handle.join().expect("handler thread should exit cleanly");
    }

    fn wait_for(condition: impl Fn() -> bool, failure: &str) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if condition() {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("{failure}");
    }

    fn wait_for_event(rx: &mut tokio::sync::mpsc::UnboundedReceiver<AppEvent>) -> AppEvent {
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            match rx.try_recv() {
                Ok(event) => return event,
                Err(TryRecvError::Empty) => thread::sleep(Duration::from_millis(10)),
                Err(TryRecvError::Disconnected) => panic!("app event channel disconnected"),
            }
        }
        panic!("timed out waiting for app event");
    }
}
