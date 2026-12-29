/*
 *  Copyright (C) 2026 Michael Bachmann
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU Affero General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

use miette::IntoDiagnostic;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tosub::Subsystem;
use worterbuch::{Args, spawn_worterbuch};
use worterbuch_client::{ServerMessage, Worterbuch, config::Config, local_client_wrapper};

const TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn local_connection_survives_dropped_subscriptions() {
    run_test("local-drop", async |s| {
        let wb = local_client(&s).await?;
        drop_subscriptions(&wb).await;
        assert_still_connected(&wb).await;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn tcp_connection_survives_dropped_subscriptions() {
    run_test("tcp-drop", async |s| {
        let wb = tcp_client(&s, 6110).await?;
        let subscriptions = drop_subscriptions(&wb).await;
        assert_still_connected(&wb).await;

        // the first event told the client that nobody is listening, so there must not be another one
        let mut messages = wb.all_messages().await.into_diagnostic()?;
        wb.set("test/new".to_owned(), 2).await.into_diagnostic()?;
        wb.set("test/a".to_owned(), 2).await.into_diagnostic()?;
        sleep(Duration::from_millis(200)).await;
        while let Ok(msg) = messages.try_recv() {
            let tid = match msg {
                ServerMessage::State(it) => it.transaction_id,
                ServerMessage::PState(it) => it.transaction_id,
                ServerMessage::LsState(it) => it.transaction_id,
                _ => continue,
            };
            assert!(!subscriptions.contains(&tid), "still subscribed: {tid}");
        }
        Ok(())
    })
    .await;
}

/// Subscription IDs of local clients are not unique, see `local_client_wrapper`.
#[tokio::test]
async fn dropped_subscription_does_not_affect_other_local_clients() {
    run_test("local-others", async |s| {
        let api = server(&s, None).await?;
        let (a, b) = (local_client_wrapper(api.clone()), local_client_wrapper(api));
        let (dropped, id_a) = a
            .subscribe_generic("test/a".to_owned(), false, false, false)
            .await
            .into_diagnostic()?;
        let (mut kept, id_b) = b
            .subscribe_generic("test/a".to_owned(), false, false, false)
            .await
            .into_diagnostic()?;
        assert_eq!(id_a, id_b);
        drop(dropped);

        for i in 0..3 {
            timeout(TIMEOUT, a.set("test/a".to_owned(), i))
                .await
                .expect("request must not hang")
                .into_diagnostic()?;
            let event = timeout(TIMEOUT, kept.recv()).await.into_diagnostic()?;
            assert_eq!(event, Some(Some(json!(i))));
            sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn requests_fail_after_closing_a_local_connection() {
    run_test("local-close", async |s| {
        let wb = local_client(&s).await?;
        wb.set("test/a".to_owned(), 1).await.into_diagnostic()?;
        let (mut subscription, _) = wb
            .subscribe_generic("test/a".to_owned(), false, true, false)
            .await
            .into_diagnostic()?;
        wb.disconnect();

        for _ in 0..3 {
            let result = timeout(TIMEOUT, wb.get::<Value>("test/a".to_owned()))
                .await
                .expect("request must not hang");
            assert!(result.is_err());
        }
        let end = timeout(TIMEOUT, subscription.recv())
            .await
            .expect("subscription must end");
        assert_eq!(end, None);
        Ok(())
    })
    .await;
}

/// Subscribes in all possible ways, drops the receivers and causes an event for each subscription.
async fn drop_subscriptions(wb: &Worterbuch) -> [u64; 3] {
    let key = || "test/a".to_owned();
    let (sub, sub_id) = wb
        .subscribe_generic(key(), false, true, false)
        .await
        .expect("subscribed");
    let (psub, psub_id) = wb
        .psubscribe_generic("test/#".to_owned(), false, true, false, None)
        .await
        .expect("subscribed");
    let (ls, ls_id) = wb
        .subscribe_ls(Some("test".to_owned()), false)
        .await
        .expect("subscribed");
    drop((sub, psub, ls));
    timeout(TIMEOUT, wb.set(key(), 1))
        .await
        .expect("request must not hang")
        .expect("set");
    sleep(Duration::from_millis(200)).await;
    [sub_id, psub_id, ls_id]
}

async fn assert_still_connected(wb: &Worterbuch) {
    let value = timeout(TIMEOUT, wb.get::<i32>("test/a".to_owned()))
        .await
        .expect("request must not hang")
        .expect("still connected");
    assert_eq!(value, Some(1));
}

async fn server(
    subsys: &Subsystem,
    tcp_port: Option<u16>,
) -> miette::Result<worterbuch::server::common::CloneableWbApi> {
    let args = Args {
        command: None,
        instance_name: None,
        #[cfg(feature = "commercial")]
        license: Some("tests/license".into()),
    };
    let mut config = worterbuch::Config::new(Some(args))
        .await
        .into_diagnostic()?;
    config.use_persistence = false;
    config.ws_endpoint = None;
    config.quic_disabled = true;
    config.unix_disabled = true;
    config.tcp_disabled = tcp_port.is_none();
    if let (Some(endpoint), Some(port)) = (config.tcp_endpoint.as_mut(), tcp_port) {
        endpoint.port = port;
    }
    spawn_worterbuch(subsys, config, None)
        .await
        .into_diagnostic()
}

async fn local_client(subsys: &Subsystem) -> miette::Result<Worterbuch> {
    Ok(local_client_wrapper(server(subsys, None).await?))
}

async fn tcp_client(subsys: &Subsystem, port: u16) -> miette::Result<Worterbuch> {
    server(subsys, Some(port)).await?;
    let config = Config::with_servers("tcp", [format!("localhost:{port}")]);
    timeout(TIMEOUT, async {
        loop {
            match worterbuch_client::connect(config.clone()).await {
                Ok((wb, _)) => break wb,
                Err(_) => sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .into_diagnostic()
}

async fn run_test<F, Fut>(name: &str, test: F)
where
    F: FnOnce(Subsystem) -> Fut + Send + 'static,
    Fut: Future<Output = miette::Result<()>> + Send + 'static,
{
    let _ = tosub::build_root(name)
        .catch_no_signals()
        .no_shutdown_on_stdin_close()
        .with_timeout(Duration::from_secs(5))
        .start(async move |s: Subsystem| {
            let result = test(s.clone()).await;
            s.request_global_shutdown();
            result
        })
        .await
        .expect("test failed");
}
