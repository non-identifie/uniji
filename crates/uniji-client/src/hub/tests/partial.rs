//! Which servers a partial merged list names partial.

use super::*;

#[tokio::test]
async fn a_core_still_reading_names_its_own_part_partial_and_a_whole_list_names_none() {
    let mut reading = Hubbed::serving_as(READING, &["own"], &[("beta", &["beta-1"])])
        .greeted()
        .await;
    let mut whole = Hubbed::serving(&["own"], &[("beta", &["beta-1"])])
        .greeted()
        .await;

    let partly = listed(&mut reading).await;
    let wholly = listed(&mut whole).await;

    assert_eq!(
        partly["result"]["_meta"]["sh.uniji/sessionList"]["partialBackends"],
        json!([READING]),
        "{partly}"
    );
    assert_eq!(
        wholly["result"]["_meta"]["sh.uniji/sessionList"],
        json!({"seq": 0}),
        "{wholly}"
    );
}
