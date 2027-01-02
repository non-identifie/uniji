//! A dial that fails for good, and one that panics.

use std::sync::atomic::{AtomicU64, Ordering as Counted};
use std::time::Duration;

use super::tests::settle;
use super::*;
use crate::Away;

#[tokio::test(start_paused = true)]
async fn a_dial_that_panics_is_a_lost_link_with_a_reason_and_is_redialled() {
    let dials = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&dials);
    let redial: Redial = Box::new(move || {
        counted.fetch_add(1, Counted::Relaxed);
        Box::pin(async { panic!("no crypto provider") })
    });
    let merge = Merge::reaching(vec![(
        "desk".into(),
        Reach::Redialled {
            connected: None,
            redial,
        },
    )]);

    tokio::time::sleep(Duration::from_secs(10)).await;

    let link = merge.link(&"desk".into());
    let Some(LinkState::Reconnecting {
        reason: Some(reason),
    }) = link
    else {
        panic!("reconnecting with a reason; got {link:?}");
    };
    assert!(reason.contains("no crypto provider"), "{reason}");
    assert!(dials.load(Counted::Relaxed) > 1);
}

#[tokio::test]
async fn a_refused_dial_is_not_redialled() {
    let dials = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&dials);
    let redial: Redial = Box::new(move || {
        counted.fetch_add(1, Counted::Relaxed);
        Box::pin(async { Err(Refused("the token is refused".to_string()).into()) })
    });
    let mut merge = Merge::reaching(vec![(
        "desk".into(),
        Reach::Redialled {
            connected: None,
            redial,
        },
    )]);
    settle(&mut merge, |merge| merge.list() != ListState::Loading).await;

    assert_eq!(
        merge.link(&"desk".into()),
        Some(LinkState::Down {
            reason: Some("the token is refused".to_string())
        })
    );
    assert_eq!(dials.load(Counted::Relaxed), 1);
}

/// A merge whose one backend, `desk`, is found away by its first dial, `closed` or not, and is
/// never reached by the second.
fn away_then_silent(closed: bool) -> Merge {
    let dials = AtomicU64::new(0);
    let redial: Redial = Box::new(move || {
        let first = dials.fetch_add(1, Counted::Relaxed) == 0;
        Box::pin(async move {
            if !first {
                std::future::pending::<()>().await;
            }
            let reason = "it is not there".to_string();
            Err(anyhow::Error::from(Away { reason, closed }).context("dialling desk"))
        })
    });
    Merge::reaching(vec![(
        "desk".into(),
        Reach::Redialled {
            connected: None,
            redial,
        },
    )])
}

#[tokio::test(start_paused = true)]
async fn a_backend_found_closed_is_away_until_it_is_dialled_again() {
    let mut merge = away_then_silent(true);
    assert!(!merge.is_away(&"desk".into()), "not looked for yet");
    settle(&mut merge, |merge| merge.list() != ListState::Loading).await;
    assert!(merge.is_away(&"desk".into()));

    tokio::time::sleep(REDIAL_FIRST * 2).await;
    assert!(!merge.is_away(&"desk".into()), "it may have opened since");
}

#[tokio::test]
async fn a_backend_that_could_not_be_looked_up_is_not_away() {
    let mut merge = away_then_silent(false);
    settle(&mut merge, |merge| merge.list() != ListState::Loading).await;
    assert!(!merge.is_away(&"desk".into()));
}
