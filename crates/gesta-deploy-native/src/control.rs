use std::{
    fs, io,
    net::SocketAddr,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::Path,
    process::ExitCode,
    time::Duration,
};

use futures_util::{
    StreamExt as _,
    stream::{self, FuturesUnordered},
};
use gesta_core::Model;
use gesta_deploy::admin::{self, Endpoint, Enumeration, Listing, Page, Pages, Selection};
use gesta_native::{InventoryPage, Native};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{UnixListener, UnixStream},
    time::timeout,
};

use crate::{deployment::active_namespace, message};

const SOCKET: &str = "admin.sock";
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
struct Owner {
    model: String,
    namespace: String,
    addr: SocketAddr,
}

/// Run alongside the scheduler when administration is enabled. The server never receives a
/// bearer over this socket. Only a client with directory access can discover the endpoint.
pub fn control(
    host: Native,
    dir: &Path,
    addr: SocketAddr,
) -> Result<impl Future<Output = Result<(), String>> + use<>, String> {
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err("admin needs a bound loopback listener".into());
    }
    if host.catalog().path().map(Path::new)
        != Some(dir.canonicalize().map_err(message)?.join("stage.sqlite").as_path())
    {
        return Err("control directory does not match host".into());
    }
    let path = dir.join(SOCKET);
    match path.symlink_metadata() {
        Ok(meta) if meta.file_type().is_socket() => fs::remove_file(&path).map_err(message)?,
        Ok(_) => return Err("invalid admin socket entry".into()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(message(e)),
    }
    let socket = UnixListener::bind(&path).map_err(message)?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).map_err(message)?;
    Ok(accept(host, socket, addr))
}

async fn accept(host: Native, socket: UnixListener, addr: SocketAddr) -> Result<(), String> {
    let owner =
        Owner { model: host.model().name().into(), namespace: host.namespace().into(), addr };
    let mut clients = FuturesUnordered::new();
    loop {
        tokio::select! {
            connection = socket.accept(), if clients.len() < 8 => {
                let (stream, _) = connection.map_err(message)?;
                clients.push(serve(&host, &owner, stream));
            }
            // An incomplete listing closes that client's connection, not the listener.
            _ = clients.next(), if !clients.is_empty() => {}
        }
    }
}

// A single connected stream pins the owner for the whole listing. Never reconnect to a new
// owner midway. Demand for the next page follows the HTTP acknowledgements of the last one.
async fn serve(host: &Native, owner: &Owner, mut conn: UnixStream) -> Result<(), String> {
    send(&mut conn, owner).await?;
    let mut after = 0;
    let mut through = None;
    loop {
        let next = timeout(Duration::from_secs(300), conn.read_u8())
            .await
            .map_err(message)?
            .map_err(message)?;
        if next != 1 {
            return Err("invalid inventory request".into());
        }
        let page = host.inventory_page(after, through).map_err(message)?;
        through = Some(page.0);
        send(&mut conn, &page).await?;
        if let Some((seq, _, _)) = page.1.last() {
            after = *seq;
        } else {
            return Ok(());
        }
    }
}

async fn send(conn: &mut UnixStream, frame: &impl Serialize) -> Result<(), String> {
    let bytes = serde_json::to_vec(frame).map_err(message)?;
    timeout(TIMEOUT, async {
        conn.write_u32(bytes.len() as u32).await?;
        conn.write_all(&bytes).await
    })
    .await
    .map_err(message)?
    .map_err(message)
}

async fn receive<T: DeserializeOwned>(conn: &mut UnixStream) -> Result<T, String> {
    timeout(TIMEOUT, async {
        let size = conn.read_u32().await.map_err(message)?;
        if size > 16 * 1024 {
            return Err("oversized control frame".into());
        }
        let mut bytes = vec![0; size as usize];
        conn.read_exact(&mut bytes).await.map_err(message)?;
        serde_json::from_slice(&bytes).map_err(message)
    })
    .await
    .map_err(message)?
}

#[derive(Default)]
struct Cursor {
    after: u64,
    high: Option<u64>,
}

impl Cursor {
    fn advance(&mut self, (high, rows): InventoryPage) -> Result<Option<Page>, String> {
        let invalid = "invalid or incomplete native inventory";
        if high != *self.high.get_or_insert(high) || rows.len() > 100 {
            return Err(invalid.into());
        }
        if rows.is_empty() {
            return (self.after == high).then_some(None).ok_or_else(|| invalid.into());
        }
        let mut page = Page { ids: Vec::new(), empty: 0 };
        let full = rows.len() == 100;
        for (seq, id, empty) in rows {
            if seq <= self.after
                || seq > high
                || id.len() != 64
                || !id.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(invalid.into());
            }
            self.after = seq;
            if empty {
                page.empty += 1;
            } else {
                page.ids.push(id);
            }
        }
        if !full && self.after < high {
            return Err(invalid.into());
        }
        Ok(Some(page))
    }
}

fn pages(conn: UnixStream) -> Pages {
    stream::try_unfold((conn, Cursor::default()), |(mut conn, mut cursor)| async move {
        conn.write_u8(1).await.map_err(message)?;
        let page = cursor.advance(receive(&mut conn).await?)?;
        Ok(page.map(|page| (page, (conn, cursor))))
    })
    .boxed_local()
}

/// Run a `gesta-deploy` admin command against the owner of `dir`. Omit the program name and
/// the application's `admin --data DIR` prefix. Native inventory is always catalog-derived.
pub async fn admin(args: &[String], dir: &Path, model: &Model, bearer: String) -> ExitCode {
    if args.iter().any(|s| s == "--authoritative") {
        eprintln!("native vault coverage cannot be certified by a supplied list");
        return ExitCode::FAILURE;
    }
    admin::run_with(args, |selection| resolve(selection, dir, model.name(), bearer)).await
}

async fn resolve(
    selection: Selection,
    dir: &Path,
    model: &str,
    bearer: String,
) -> Result<Endpoint, String> {
    if selection.stage.is_some() || selection.store.is_some() || selection.worker.is_some() {
        return Err("select the native stage with --data".into());
    }
    if let Some(url) = selection.url {
        if selection.enumeration.is_some() {
            return Err("an explicit endpoint cannot use the native inventory".into());
        }
        return Ok(Endpoint { url, key: None, listing: None });
    }
    let path = dir.join(SOCKET);
    let root = dir.symlink_metadata().map_err(message)?;
    let socket = path.symlink_metadata().map_err(message)?;
    let db = dir.join("stage.sqlite");
    let file = db.symlink_metadata().map_err(message)?;
    if !root.is_dir()
        || !socket.file_type().is_socket()
        || !file.is_file()
        || [&root, &socket, &file].iter().any(|m| m.permissions().mode() & 0o077 != 0)
    {
        return Err("expected a private native stage and control socket".into());
    }
    let mut conn =
        timeout(TIMEOUT, UnixStream::connect(path)).await.map_err(message)?.map_err(message)?;
    let owner: Owner = receive(&mut conn).await?;
    let catalog =
        Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(message)?;
    let namespace = active_namespace(&catalog, model)?;
    if owner.model != model
        || owner.namespace != namespace
        || !owner.addr.ip().is_loopback()
        || owner.addr.port() == 0
    {
        return Err("control endpoint does not match this deployment".into());
    }
    let listing = selection.enumeration.map(|kind| match kind {
        Enumeration::Directory => Listing::Directory(pages(conn)),
        Enumeration::Vault => Listing::Vault { model: owner.model, namespace, pages: pages(conn) },
    });
    Ok(Endpoint { url: format!("http://{}", owner.addr), key: Some(bearer), listing })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn interrupted_listing_must_not_look_complete_even_after_last_nonempty_page() {
        let (client, mut owner) = UnixStream::pair().unwrap();
        let mut pages = pages(client);
        send(
            &mut owner,
            &(42_u64, vec![(40_u64, "a".repeat(64), true), (42, "b".repeat(64), false)]),
        )
        .await
        .unwrap();
        let page = pages.next().await.unwrap().unwrap();
        assert_eq!(page.empty, 1);
        assert_eq!(page.ids, ["b".repeat(64)]);
        drop(owner);
        assert!(pages.next().await.unwrap().is_err());
    }

    #[test]
    fn cursor_rejects_a_changed_watermark_and_an_early_end() {
        let mut cursor = Cursor::default();
        let rows = (1..=100).map(|i| (i, format!("{i:064x}"), false)).collect();
        cursor.advance((101, rows)).unwrap();
        assert!(cursor.advance((100, vec![])).is_err());
        assert!(cursor.advance((101, vec![])).is_err());
        assert!(cursor.advance((101, vec![(100, "b".repeat(64), false)])).is_err());
    }

    #[tokio::test]
    async fn explicit_url_cannot_use_stage_credentials_or_inventory() {
        let selection = |enumeration| Selection {
            stage: None,
            store: None,
            worker: None,
            url: Some("http://127.0.0.1:8789".into()),
            enumeration,
        };
        let resolve = |s| resolve(s, Path::new("."), "Test", "private".into());
        let endpoint = resolve(selection(None)).await.unwrap();
        assert!(endpoint.key.is_none() && endpoint.listing.is_none());
        assert!(resolve(selection(Some(Enumeration::Directory))).await.is_err());
    }

    #[tokio::test]
    async fn listing_checks_the_live_owner_and_the_stage_before_using_a_bearer() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("d");
        let host = crate::tests::application(crate::tests::KEY).open(&dir).unwrap();
        let addr = "127.0.0.1:8788".parse().unwrap();
        let control = control(host, &dir, addr).unwrap();
        let select = || Selection {
            stage: None,
            store: None,
            worker: None,
            url: None,
            enumeration: Some(Enumeration::Directory),
        };
        tokio::select! {
            result = control => panic!("unexpected control exit: {result:?}"),
            () = async {
                assert!(resolve(select(), &dir, "Other", "key".into()).await.is_err());
                let endpoint = resolve(select(), &dir, "Test", "key".into()).await.unwrap();
                assert_eq!(endpoint.url, format!("http://{addr}"));
                let Some(Listing::Directory(mut pages)) = endpoint.listing else { panic!("missing listing") };
                assert!(pages.next().await.is_none());
            } => {}
        }
    }
}
