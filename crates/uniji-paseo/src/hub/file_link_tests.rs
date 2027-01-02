use uniji_protocol::entry::EntryBody;
use uniji_protocol::external_link::message_external_links;
use uniji_protocol::file_link::{FileLink, message_links};
use uniji_protocol::prompt::file_uri;
use uniji_server::file_links::host_media_id;

use super::*;
use crate::fixtures::pumped;

const ROOT: &str = "/w/proj";
/// What the fake explorer refuses as Paseo refuses a file over `maxBytes`.
const TOO_LARGE_FILE: &[u8] = b"<over maxBytes>";
/// What the fake explorer refuses as a directory, and as a link out of its project.
const DIRECTORY: &[u8] = b"<a directory>";
const LINK_OUT: &[u8] = b"<a link out>";

fn png() -> Vec<u8> {
    let mut png = Vec::new();
    image::RgbImage::new(3, 2)
        .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
        .expect("encodes");
    png
}

/// A Paseo with one project, `root`, whose explorer serves `files` only under it.
async fn hub_over(
    host: Host,
    root: String,
    files: Vec<(String, Vec<u8>)>,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
    paseo_over(host, root, files, Vec::new(), None).await
}

async fn hub_on_disk(root: &Path) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
    let host = Host {
        files: HostFiles::OnThisDisk,
        ..Host::default()
    };
    hub_over(host, root.to_string_lossy().into_owned(), Vec::new()).await
}

/// [`hub_over`], whose timeline for every agent is `timeline`, answered after `delay`.
async fn paseo_over(
    host: Host,
    root: String,
    files: Vec<(String, Vec<u8>)>,
    timeline: Vec<Value>,
    delay: Option<Duration>,
) -> (Arc<Hub>, Arc<std::sync::Mutex<Vec<Value>>>) {
    let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&reads);
    let delayed = delay.map(|delay| ("fetch_agent_timeline_request", delay));
    let (upstream, _) =
        crate::upstream::fake_delaying(delayed, move |request| {
            match request["type"].as_str().unwrap_or_default() {
                "fetch_agent_timeline_request" => {
                    vec![json!({"type": "fetch_agent_timeline_response", "payload": {
                        "entries": timeline.clone(),
                    }})]
                }
                "fetch_agents_request" => {
                    vec![json!({"type": "fetch_agents_response", "payload": {
                        "entries": [], "pageInfo": {"hasMore": false},
                    }})]
                }
                "project.list.request" => vec![json!({"type": "reply", "payload": {
                    "projects": [{"projectRootPath": root}],
                }})],
                "file_explorer_request" => {
                    seen.lock().expect("unpoisoned").push(request.clone());
                    let path = request["path"].as_str().unwrap_or_default();
                    let inside =
                        Path::new(path).starts_with(request["cwd"].as_str().unwrap_or("?"));
                    match files.iter().find(|(at, _)| at == path) {
                        Some((_, bytes)) if inside && bytes == TOO_LARGE_FILE => {
                            vec![json!({"type": "file_explorer_response",
                            "payload": {"error": crate::upstream::TOO_LARGE}})]
                        }
                        Some((_, bytes)) if inside && (bytes == DIRECTORY || bytes == LINK_OUT) => {
                            let error = if bytes == DIRECTORY {
                                NOT_A_FILE
                            } else {
                                OUTSIDE_WORKSPACE
                            };
                            vec![json!({"type": "file_explorer_response",
                            "payload": {"error": error}})]
                        }
                        Some((_, bytes)) if inside => crate::upstream::fake_file_read(
                            request,
                            "application/octet-stream",
                            bytes,
                        ),
                        _ => vec![json!({"type": "file_explorer_response",
                        "payload": {"error": format!("ENOENT: no such file, open '{path}'")}})],
                    }
                }
                _ => vec![json!({"type": "reply", "payload": {"entries": []}})],
            }
        });
    let hub = Hub::start_hosted(upstream, ServerInfo::default(), host, Kept::default())
        .await
        .expect("started");
    (hub, reads)
}

fn agent_in(cwd: &str) -> AgentSnapshot {
    serde_json::from_value(json!({
        "id": "a1", "provider": "claude", "cwd": cwd, "createdAt": "2026-09-28T14:00:00Z",
        "updatedAt": "2026-09-28T14:01:00Z", "status": "running",
    }))
    .expect("agent")
}

async fn open_in(hub: &Hub, cwd: &str) {
    let transcript = Transcript::new("a1".into(), Some(PathBuf::from(cwd)));
    let session = Session {
        agent: Some(agent_in(cwd)),
        fold: Fold::Held(Box::new(transcript)),
        ..Session::default()
    };
    hub.inner.lock().await.sessions.insert("a1".into(), session);
}

fn stream(event: &Value) -> Value {
    json!({"type": "agent_stream", "payload": {
        "agentId": "a1", "timestamp": "2026-10-19T00:00:00Z", "event": event,
    }})
}

/// Plays a turn whose reply is `text`, and returns what it emitted up to its end.
async fn reply(hub: &Arc<Hub>, text: &str) -> Vec<Event> {
    let mut events = hub.events.subscribe();
    let pushes = pumped(hub);
    for event in [
        json!({"type": "timeline", "turnId": "t1",
            "item": {"type": "assistant_message", "text": text}}),
        json!({"type": "turn_completed"}),
    ] {
        pushes.send(stream(&event)).expect("pushed");
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut seen = Vec::new();
        loop {
            let (event, _) = events.recv().await.expect("an event");
            let ended = matches!(&event, Event::TranscriptEntry(entry)
                if matches!(entry.entry.body, EntryBody::TurnEnd(_)));
            seen.push(event);
            if ended {
                return seen;
            }
        }
    })
    .await
    .expect("the turn ends")
}

fn reply_row(text: &str) -> Value {
    json!({"item": {"type": "assistant_message", "text": text}, "turnId": "t1",
           "timestamp": "2026-10-19T00:00:00Z", "seqStart": 1, "seqEnd": 1})
}

async fn message_links_of(hub: &Hub) -> Vec<FileLink> {
    let inner = hub.inner.lock().await;
    inner
        .transcript("a1")
        .expect("a fold")
        .entries()
        .iter()
        .flat_map(|entry| message_links(&entry.body))
        .collect()
}

async fn fetched(hub: &Hub, uri: &str, session_id: Option<&str>) -> Reply {
    hub.fetch(FetchFileRequest {
        agent: None,
        uri: uri.to_string(),
        session_id: session_id.map(str::to_string),
        preview: None,
    })
    .await
}

fn blob(reply: Reply) -> (Vec<u8>, String) {
    let fetched: BlobResourceContents =
        serde_json::from_value(reply.expect("fetched")).expect("a blob");
    (
        data_encoding::BASE64
            .decode(fetched.blob.as_bytes())
            .expect("base64"),
        fetched.mime_type.expect("a type").to_string(),
    )
}

fn refused_code(reply: Reply) -> i64 {
    reply.expect_err("refused").code
}

#[tokio::test]
async fn a_reply_through_paseo_links_a_text_file_to_the_reader_and_an_image_as_media() {
    let image = png();
    let (hub, reads) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![
            (format!("{ROOT}/notes.md"), b"# Notes\n".to_vec()),
            (format!("{ROOT}/shot.png"), image.clone()),
            ("/etc/hosts".into(), b"127.0.0.1\n".to_vec()),
        ],
    )
    .await;
    open_in(&hub, ROOT).await;

    let events = reply(
        &hub,
        "See `notes.md`, `shot.png`, `gone.rs` and `/etc/hosts`.",
    )
    .await;

    let linked_at = events
        .iter()
        .position(|event| matches!(event, Event::TranscriptUpdate(_)))
        .expect("the message is linked");
    let ended_at = events.len() - 1;
    assert!(linked_at < ended_at, "linked before the turn ended");
    let links: Vec<_> = message_links_of(&hub)
        .await
        .into_iter()
        .map(|link| (link.uri, link.mime_type))
        .collect();
    let media = media_uri(&host_media_id(Path::new(&format!("{ROOT}/shot.png"))));
    assert_eq!(
        links,
        [
            (file_uri(Path::new(&format!("{ROOT}/notes.md"))), None),
            (media.clone(), Some("image/png".to_string())),
        ]
    );
    assert!(
        reads
            .lock()
            .expect("unpoisoned")
            .iter()
            .all(|read| read["cwd"] == ROOT),
        "every lookup is confined to the project"
    );

    let (text, mime) = blob(
        fetched(
            &hub,
            &file_uri(Path::new(&format!("{ROOT}/notes.md"))),
            None,
        )
        .await,
    );
    assert_eq!(
        (text.as_slice(), mime.as_str()),
        (&b"# Notes\n"[..], "text/markdown")
    );
    let (bytes, mime) = blob(fetched(&hub, &media, Some("a1")).await);
    assert_eq!((bytes, mime.as_str()), (image, "image/png"));
    let last = reads.lock().expect("unpoisoned").last().cloned();
    assert_eq!(
        last.map(|read| (read["cwd"].clone(), read["path"].clone())),
        Some((json!(ROOT), json!(format!("{ROOT}/shot.png")))),
        "a media fetch reads again under its project"
    );
    assert_eq!(
        refused_code(fetched(&hub, &media, None).await),
        error_code::RESOURCE_NOT_FOUND
    );
}

#[tokio::test]
async fn a_reply_through_paseo_links_a_video_an_image_a_sound_and_a_pdf_by_absolute_path() {
    let media: [(&str, Vec<u8>, &str); 4] = [
        (
            "clip.mp4",
            b"\0\0\0\x18ftypisom\0\0\x02\0isomiso2".to_vec(),
            "video/mp4",
        ),
        ("shot.png", png(), "image/png"),
        (
            "memo.m4a",
            b"\0\0\0\x1cftypM4A \0\0\0\0M4A isom".to_vec(),
            "audio/mp4",
        ),
        (
            "spec.pdf",
            b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n".to_vec(),
            "application/pdf",
        ),
    ];
    let path = |name: &str| format!("{ROOT}/{name}");
    let (hub, _reads) = hub_over(
        Host::default(),
        ROOT.into(),
        media
            .iter()
            .map(|(name, bytes, _)| (path(name), bytes.clone()))
            .collect(),
    )
    .await;
    open_in(&hub, ROOT).await;
    let named: Vec<String> = media
        .iter()
        .map(|(name, _, _)| format!("`{}`", path(name)))
        .collect();

    let text = named.join(" ");

    reply(&hub, &text).await;

    let links: Vec<_> = message_links_of(&hub)
        .await
        .into_iter()
        .map(|link| {
            (
                text[link.start as usize..link.end as usize].to_string(),
                link.uri,
                link.mime_type,
            )
        })
        .collect();
    let expected: Vec<_> = media
        .iter()
        .map(|(name, _, mime)| {
            (
                path(name),
                media_uri(&host_media_id(Path::new(&path(name)))),
                Some((*mime).to_string()),
            )
        })
        .collect();
    assert_eq!(links, expected);
}

#[tokio::test]
async fn a_linked_file_the_message_also_shows_as_an_image_is_fetched_as_linked() {
    let image = png();
    let shot = format!("{ROOT}/shot.png");
    let (hub, reads) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![(shot.clone(), image.clone())],
    )
    .await;
    open_in(&hub, ROOT).await;

    reply(&hub, &format!("See `shot.png`: ![shot]({shot})")).await;
    reads.lock().expect("unpoisoned").clear();

    let media = media_uri(&host_media_id(Path::new(&shot)));
    let (bytes, mime) = blob(fetched(&hub, &media, Some("a1")).await);
    assert_eq!((bytes, mime.as_str()), (image, "image/png"));
    let read = reads.lock().expect("unpoisoned").first().cloned();
    assert_eq!(
        read.map(|read| read["cwd"].clone()),
        Some(json!(ROOT)),
        "read under its project"
    );
    for session in [None, Some("a2")] {
        assert_eq!(
            refused_code(fetched(&hub, &media, session).await),
            error_code::RESOURCE_NOT_FOUND,
            "{session:?}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn on_this_disk_a_parent_part_climbs_from_where_a_symlink_points() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let root = dir.path().canonicalize().expect("canonical");
    std::fs::create_dir_all(root.join("docs/chapter")).expect("made");
    std::fs::write(root.join("docs/index.md"), "# Docs\n").expect("written");
    std::fs::write(root.join("index.md"), "# Root\n").expect("written");
    std::os::unix::fs::symlink(root.join("docs/chapter"), root.join("alias")).expect("linked");
    let (hub, _) = hub_on_disk(&root).await;
    open_in(&hub, &root.to_string_lossy()).await;

    reply(&hub, "See `alias/../index.md`.").await;

    let links: Vec<_> = message_links_of(&hub)
        .await
        .into_iter()
        .map(|link| link.uri)
        .collect();
    assert_eq!(links, [file_uri(&root.join("docs/index.md"))]);
    let (text, _) = blob(fetched(&hub, &file_uri(&root.join("alias/../index.md")), None).await);
    assert_eq!(text, b"# Docs\n");
}

#[cfg(unix)]
#[tokio::test]
async fn a_linked_file_swapped_for_a_fifo_is_not_found() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let root = dir.path().canonicalize().expect("canonical");
    let shot = root.join("shot.png");
    std::fs::write(&shot, png()).expect("written");
    let (hub, _) = hub_on_disk(&root).await;
    open_in(&hub, &root.to_string_lossy()).await;
    reply(&hub, "See `shot.png`.").await;
    let media = media_uri(&host_media_id(&shot));
    assert!(
        message_links_of(&hub)
            .await
            .iter()
            .any(|link| link.uri == media),
        "linked"
    );

    std::fs::remove_file(&shot).expect("removed");
    let made = std::process::Command::new("mkfifo")
        .arg(&shot)
        .status()
        .expect("mkfifo runs");
    assert!(made.success());

    let fetch = tokio::time::timeout(Duration::from_secs(5), fetched(&hub, &media, Some("a1")))
        .await
        .expect("answered without opening the FIFO");
    assert_eq!(refused_code(fetch), error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_turn_ended_by_the_next_turns_item_is_linked_before_it_ends() {
    let (hub, _) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![(format!("{ROOT}/notes.md"), b"# Notes\n".to_vec())],
    )
    .await;
    open_in(&hub, ROOT).await;
    let mut events = hub.events.subscribe();
    let pushes = pumped(&hub);
    for event in [
        json!({"type": "timeline", "turnId": "t1",
            "item": {"type": "assistant_message", "text": "See `notes.md`."}}),
        json!({"type": "timeline", "turnId": "t2",
            "item": {"type": "assistant_message", "text": "Next."}}),
    ] {
        pushes.send(stream(&event)).expect("pushed");
    }

    let linked_first = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (event, _) = events.recv().await.expect("an event");
            match &event {
                Event::TranscriptUpdate(_) => return true,
                Event::TranscriptEntry(entry)
                    if matches!(entry.entry.body, EntryBody::TurnEnd(_)) =>
                {
                    return false;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the first turn ends");

    assert!(linked_first, "linked before its turn end");
    assert_eq!(
        message_links_of(&hub)
            .await
            .into_iter()
            .map(|link| link.uri)
            .collect::<Vec<_>>(),
        [file_uri(Path::new(&format!("{ROOT}/notes.md")))]
    );
}

#[tokio::test]
async fn a_file_a_turn_names_twice_is_asked_for_once() {
    let files = vec![(format!("{ROOT}/notes.md"), b"# Notes\n".to_vec())];
    let (hub, reads) = hub_over(Host::default(), ROOT.into(), files).await;
    open_in(&hub, ROOT).await;

    reply(
        &hub,
        &format!("`notes.md`, `notes.md:1` and `{ROOT}/notes.md`"),
    )
    .await;

    assert_eq!(message_links_of(&hub).await.len(), 3);
    assert_eq!(reads.lock().expect("unpoisoned").len(), 1);
}

#[tokio::test]
async fn a_transcript_folded_again_carries_the_links_its_turn_gained() {
    const TEXT: &str = "See `notes.md` and `shot.png`.";
    let files = vec![
        (format!("{ROOT}/notes.md"), b"# Notes\n".to_vec()),
        (format!("{ROOT}/shot.png"), png()),
    ];
    let (hub, reads) = paseo_over(
        Host::default(),
        ROOT.into(),
        files,
        vec![reply_row(TEXT)],
        None,
    )
    .await;
    open_in(&hub, ROOT).await;
    reply(&hub, TEXT).await;
    let linked = message_links_of(&hub).await;
    assert_eq!(linked.len(), 2);
    let read_before = reads.lock().expect("unpoisoned").len();

    hub.inner
        .lock()
        .await
        .sessions
        .get_mut("a1")
        .expect("held")
        .drop_fold();
    hub.seed_known("a1").await.expect("seeded");

    assert_eq!(message_links_of(&hub).await, linked);
    assert_eq!(
        reads.lock().expect("unpoisoned").len(),
        read_before,
        "the links are the ones kept, not read again"
    );
}

#[tokio::test]
async fn every_turn_that_ends_while_the_session_opens_is_linked_before_it_is_replayed() {
    let files = vec![
        (format!("{ROOT}/notes.md"), b"# Notes\n".to_vec()),
        (format!("{ROOT}/todo.md"), b"- [ ] ship\n".to_vec()),
    ];
    let delay = Some(Duration::from_millis(200));
    let (hub, _) = paseo_over(Host::default(), ROOT.into(), files, Vec::new(), delay).await;
    let listed = Session {
        agent: Some(agent_in(ROOT)),
        ..Session::default()
    };
    hub.inner.lock().await.sessions.insert("a1".into(), listed);
    let pushes = pumped(&hub);
    let opening = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { hub.seed_known("a1").await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(
            hub.inner.lock().await.sessions["a1"].fold,
            Fold::Reading { .. }
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the open fetches the history");

    for event in [
        json!({"type": "timeline", "turnId": "t1",
            "item": {"type": "assistant_message", "text": "See `notes.md`."}}),
        json!({"type": "turn_completed"}),
        json!({"type": "timeline", "turnId": "t2",
            "item": {"type": "assistant_message", "text": "Then `todo.md`."}}),
        json!({"type": "turn_completed"}),
    ] {
        pushes.send(stream(&event)).expect("pushed");
    }
    opening.await.expect("joined").expect("seeded");

    let links = message_links_of(&hub).await;
    assert_eq!(
        links
            .iter()
            .map(|link| link.uri.clone())
            .collect::<Vec<_>>(),
        [
            file_uri(Path::new(&format!("{ROOT}/notes.md"))),
            file_uri(Path::new(&format!("{ROOT}/todo.md"))),
        ]
    );
}

#[tokio::test]
async fn a_path_fetch_of_a_directory_or_a_link_out_of_the_project_is_not_found() {
    let (hub, _) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![
            (format!("{ROOT}/docs"), DIRECTORY.to_vec()),
            (format!("{ROOT}/out.md"), LINK_OUT.to_vec()),
        ],
    )
    .await;

    for name in ["docs", "out.md"] {
        let uri = file_uri(Path::new(&format!("{ROOT}/{name}")));
        assert_eq!(
            refused_code(fetched(&hub, &uri, None).await),
            error_code::RESOURCE_NOT_FOUND,
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_path_fetch_over_the_limit_is_too_large_only_when_it_may_be_served() {
    let (hub, _) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![
            (format!("{ROOT}/big.tiff"), TOO_LARGE_FILE.to_vec()),
            (format!("{ROOT}/big.png"), TOO_LARGE_FILE.to_vec()),
            (format!("{ROOT}/big.log"), TOO_LARGE_FILE.to_vec()),
        ],
    )
    .await;

    let media = fetched(
        &hub,
        &file_uri(Path::new(&format!("{ROOT}/big.tiff"))),
        None,
    )
    .await;
    let image = fetched(&hub, &file_uri(Path::new(&format!("{ROOT}/big.png"))), None).await;
    let text = fetched(&hub, &file_uri(Path::new(&format!("{ROOT}/big.log"))), None).await;

    assert_eq!(refused_code(media), error_code::RESOURCE_NOT_FOUND);
    assert_eq!(image.expect_err("refused").reason(), Some("tooLarge"));
    assert_eq!(
        text.expect_err("refused").reason(),
        Some("tooLarge"),
        "a name no media type claims may be text"
    );
}

#[tokio::test]
async fn a_path_fetch_on_this_disk_types_a_file_before_its_size() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let root = dir.path().canonicalize().expect("canonical");
    let over = usize::try_from(upload::MAX_UPLOAD + 1).expect("fits");
    let mut big_png = png();
    big_png.resize(over, 0);
    std::fs::write(root.join("big.png"), &big_png).expect("written");
    std::fs::write(root.join("big.bin"), vec![0; over]).expect("written");
    std::fs::write(root.join("big.log"), vec![b'a'; over]).expect("written");
    let (hub, _) = hub_on_disk(&root).await;

    let media = fetched(&hub, &file_uri(&root.join("big.bin")), None).await;
    let image = fetched(&hub, &file_uri(&root.join("big.png")), None).await;
    let text = fetched(&hub, &file_uri(&root.join("big.log")), None).await;

    assert_eq!(refused_code(media), error_code::RESOURCE_NOT_FOUND);
    assert_eq!(image.expect_err("refused").reason(), Some("tooLarge"));
    assert_eq!(text.expect_err("refused").reason(), Some("tooLarge"));
}

#[tokio::test]
async fn a_path_fetch_serves_an_image_through_paseo_and_on_this_disk() {
    const JPEG: &[u8] = b"\xff\xd8\xff\xe0\0\x10JFIF";
    let dir = tempfile::tempdir().expect("a temp dir");
    let root = dir.path().canonicalize().expect("canonical");
    std::fs::write(root.join("shot.png"), png()).expect("written");
    std::fs::write(root.join("photo.jpg"), JPEG).expect("written");
    std::fs::write(root.join("notes.png"), b"plain words").expect("written");
    let outside = tempfile::tempdir().expect("outside");
    std::fs::write(outside.path().join("out.png"), png()).expect("written");
    std::os::unix::fs::symlink(outside.path().join("out.png"), root.join("out.png"))
        .expect("linked");
    let (on_disk, _) = hub_on_disk(&root).await;
    let (through_paseo, _) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![
            (format!("{ROOT}/shot.png"), png()),
            (format!("{ROOT}/photo.jpg"), JPEG.to_vec()),
            (format!("{ROOT}/notes.png"), b"plain words".to_vec()),
            (format!("{ROOT}/out.png"), LINK_OUT.to_vec()),
        ],
    )
    .await;

    for (hub, root) in [
        (&on_disk, root.as_path()),
        (&through_paseo, Path::new(ROOT)),
    ] {
        for (name, bytes, mime_type) in [
            ("shot.png", png(), "image/png"),
            ("photo.jpg", JPEG.to_vec(), "image/jpeg"),
            ("notes.png", b"plain words".to_vec(), "text/plain"),
        ] {
            let read = blob(fetched(hub, &file_uri(&root.join(name)), None).await);
            assert_eq!(read, (bytes, mime_type.to_string()), "{name}");
        }
        let out = fetched(hub, &file_uri(&root.join("out.png")), None).await;
        assert_eq!(refused_code(out), error_code::RESOURCE_NOT_FOUND);
    }
}

#[tokio::test]
async fn a_path_fetch_reads_only_a_type_it_serves_inside_a_project() {
    let (hub, _) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![
            (
                format!("{ROOT}/bundle.zip"),
                b"PK\x03\x04\x14\0\0\0".to_vec(),
            ),
            ("/etc/shot.png".into(), png()),
            ("/etc/hosts".into(), b"127.0.0.1\n".to_vec()),
        ],
    )
    .await;

    for path in [
        format!("{ROOT}/bundle.zip"),
        "/etc/hosts".into(),
        "/etc/shot.png".into(),
        format!("{ROOT}/gone.md"),
    ] {
        assert_eq!(
            refused_code(fetched(&hub, &file_uri(Path::new(&path)), None).await),
            error_code::RESOURCE_NOT_FOUND,
            "{path}"
        );
    }
}

#[tokio::test]
async fn a_reply_on_paseos_own_host_links_the_canonical_file() {
    let dir = tempfile::tempdir().expect("temp dir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical");
    std::fs::create_dir(root.join("src")).expect("dir");
    std::fs::write(root.join("src/main.rs"), "fn main() {}\n").expect("file");
    std::fs::write(root.join("clip.pdf"), b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n").expect("file");
    let outside = tempfile::NamedTempFile::new().expect("outside");
    let (hub, reads) = hub_on_disk(&root).await;
    let cwd = root.join("src");
    open_in(&hub, &cwd.display().to_string()).await;

    let text = format!(
        "`main.rs:3`, [the clip](../clip.pdf) and `{}`",
        outside.path().display()
    );
    reply(&hub, &text).await;

    let links: Vec<_> = message_links_of(&hub)
        .await
        .into_iter()
        .map(|link| (link.uri, link.mime_type, link.line))
        .collect();
    assert_eq!(
        links,
        [
            (file_uri(&root.join("src/main.rs")), None, Some(3)),
            (
                media_uri(&host_media_id(&root.join("clip.pdf"))),
                Some("application/pdf".to_string()),
                None
            ),
        ]
    );
    assert_eq!(*reads.lock().expect("unpoisoned"), [] as [Value; 0]);
    let (text, _) = blob(fetched(&hub, &file_uri(&root.join("src/main.rs")), None).await);
    assert_eq!(text, b"fn main() {}\n");
}

#[tokio::test]
async fn a_markdown_file_fetched_by_path_carries_its_links_to_text() {
    let (hub, _) = hub_over(
        Host::default(),
        ROOT.into(),
        vec![
            (
                format!("{ROOT}/docs/a.md"),
                b"[b](b.md) and [shot](../shot.png)".to_vec(),
            ),
            (format!("{ROOT}/docs/b.md"), b"# b\n".to_vec()),
            (format!("{ROOT}/shot.png"), png()),
        ],
    )
    .await;

    let fetched: BlobResourceContents = serde_json::from_value(
        fetched(
            &hub,
            &file_uri(Path::new(&format!("{ROOT}/docs/a.md"))),
            None,
        )
        .await
        .expect("fetched"),
    )
    .expect("a blob");

    let links = uniji_protocol::file_link::blob_links(&fetched);
    assert_eq!(
        links
            .iter()
            .map(|link| link.uri.clone())
            .collect::<Vec<_>>(),
        [file_uri(Path::new(&format!("{ROOT}/docs/b.md")))]
    );
}

#[tokio::test]
async fn a_session_marks_the_same_references_live_and_read_back_from_paseo() {
    const RUN: &str = "https://github.com/acme/app/actions/runs/42";
    const ASKED: &str = "Look at https://github.com/acme/app/issues/7, please";
    let items = [
        json!({"type": "user_message", "text": ASKED, "messageId": "u1"}),
        json!({"type": "assistant_message", "text": format!("`gone.md`: {RUN}")}),
    ];
    let rows = items
        .iter()
        .zip(1..)
        .map(|(item, seq)| {
            json!({"item": item, "turnId": "t1", "timestamp": "2026-10-19T00:00:00Z",
                   "seqStart": seq, "seqEnd": seq})
        })
        .collect();
    let (hub, _) = paseo_over(Host::default(), ROOT.into(), Vec::new(), rows, None).await;
    open_in(&hub, ROOT).await;
    let mut events = hub.events.subscribe();
    let pushes = pumped(&hub);
    for item in items {
        let event = json!({"type": "timeline", "turnId": "t1", "item": item});
        pushes.send(stream(&event)).expect("pushed");
    }
    pushes
        .send(stream(&json!({"type": "turn_completed"})))
        .expect("pushed");
    tokio::time::timeout(Duration::from_secs(5), async {
        while events
            .recv()
            .await
            .expect("an event")
            .0
            .turn_end()
            .is_none()
        {}
    })
    .await
    .expect("the turn ends");

    assert_eq!(external_labels(&hub).await, [["app#7"], ["app · run"]]);

    {
        let mut inner = hub.inner.lock().await;
        let session = inner.sessions.get_mut("a1").expect("held");
        session.drop_fold();
        session.summary = None;
    }
    hub.seed_known("a1").await.expect("seeded");

    assert_eq!(external_labels(&hub).await, [["app#7"], ["app · run"]]);
}

async fn external_labels(hub: &Hub) -> Vec<Vec<String>> {
    let inner = hub.inner.lock().await;
    let transcript = inner.transcript("a1").expect("a fold");
    transcript
        .entries()
        .iter()
        .filter(|entry| {
            matches!(
                entry.body,
                EntryBody::UserMessage(_) | EntryBody::AgentMessage(_)
            )
        })
        .map(|entry| {
            message_external_links(&entry.body)
                .into_iter()
                .map(|link| link.label)
                .collect()
        })
        .collect()
}
