//! The translator against a recording of a real Paseo's wire, with no daemon,
//! credentials or network.

use std::path::PathBuf;

use uniji_paseo::testing::FakePaseo;
use uniji_paseo::testing::tape::Tape;
use uniji_paseo::{Delivery, Endpoint, Pipe, open_pipe};
use uniji_probe::{CASES, Expect, Wire, run};

const RECORDING: &str = include_str!("fixtures/paseo-0.17.6.wire.jsonl");

struct PipeWire(Pipe);

impl Wire for PipeWire {
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
        std::future::ready(
            self.0
                .send(frame)
                .map_err(|_| anyhow::anyhow!("the pipe closed")),
        )
    }

    async fn next(&mut self) -> Option<String> {
        match self.0.next().await {
            Delivery::Frame(frame) => Some(frame),
            Delivery::Closed(_) => None,
        }
    }
}

#[tokio::test]
async fn the_recorded_wire_carries_the_probe_scenario_to_a_client() {
    let header = Tape::parse(RECORDING).header().clone();
    let paseo = FakePaseo::start_playing(RECORDING).await;
    let expect = Expect {
        version: header["paseo"].as_str().expect("a version").into(),
        adapter: Some("cassette".into()),
        cwd: Some(PathBuf::from(header["home"].as_str().expect("a home"))),
        // Paseo keeps no permission in an agent's timeline.
        unreplayed: vec!["_sh.uniji/permission".into()],
        session: None,
    };
    let mut opened = 0;
    let readings = run(
        async || {
            opened += 1;
            open_pipe(Endpoint::Direct {
                url: paseo.url.clone(),
                password: None,
                client_id: format!("replay-{opened}"),
            })
            .await
            .map(PipeWire)
            .map_err(|error| anyhow::anyhow!("{error:?}"))
        },
        &expect,
    )
    .await;
    let failed: Vec<&str> = CASES
        .iter()
        .copied()
        .filter(|case| {
            !readings
                .iter()
                .any(|reading| reading.case == *case && reading.ok)
        })
        .collect();
    assert!(
        failed.is_empty(),
        "failed or absent: {failed:?}\n{readings:#?}"
    );
}
