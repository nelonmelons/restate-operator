//! e2e for the controller's introspection SQL (`sql::LIST_DEPLOYMENTS_QUERY`).
//!
//! The query decides whether a deployment is still in use, and so whether the controller may
//! tear down the ReplicaSet / Knative Configuration behind it. It is coupled to Restate's
//! introspection schema -- `sys_deployment`, `sys_service`, `sys_invocation_status`, and the
//! literal `completed` status value -- none of which this repo controls. This test runs the
//! query text verbatim against a real restate-server, driving the states the controller
//! actually reasons about: latest, superseded-and-drained, superseded-but-still-draining.
//!
//! Ignored by default because it needs Docker (and pulls the Restate image):
//!
//!     just test-e2e
//!     RESTATE_IMAGE=docker.io/restatedev/restate:1.6 just test-e2e

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::process::Command;
use std::time::{Duration, Instant};

use restate_operator::controllers::restatedeployment::sql::{
    DeploymentQueryResult, LIST_DEPLOYMENTS_QUERY,
};
use restate_sdk::prelude::*;
use serde_json::json;
use tokio::net::TcpListener;

const IMAGE: &str = "docker.io/restatedev/restate:latest";

/// Restate reaches the service endpoints served by this test process over the docker
/// host-gateway; the containers themselves only publish ingress and admin.
const HOST_GATEWAY: &str = "host.docker.internal";

/// Budget for a fresh server to place its partitions, and for invocation state to settle.
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(90);

/// Long enough that the invocation is reliably still in flight while we register over it,
/// short enough not to dominate the test.
const SLOW_HANDLER_SLEEP: Duration = Duration::from_secs(6);

struct Greeter;

#[service]
impl Greeter {
    #[handler]
    async fn greet(&self, _ctx: Context<'_>, name: String) -> HandlerResult<String> {
        Ok(format!("Greetings {name}"))
    }

    /// Sleeps, so the invocation stays pinned to its deployment (suspended, not completed)
    /// while the test registers a newer one over the top of it.
    #[handler]
    async fn slow(&self, ctx: Context<'_>) -> HandlerResult<()> {
        ctx.sleep(SLOW_HANDLER_SLEEP).await?;
        Ok(())
    }
}

/// A restate-server in Docker, torn down on drop.
struct RestateServer {
    container_id: String,
    ingress_url: String,
    admin_url: String,
}

impl RestateServer {
    fn start() -> Self {
        let image = std::env::var("RESTATE_IMAGE").unwrap_or_else(|_| IMAGE.to_string());

        // A single-node server provisions itself on startup. Readiness is polled on the query
        // engine (see Admin::query) rather than /health, which answers well before the
        // partitions the introspection tables are scanned from have been placed.
        let container_id = docker(&[
            "run",
            "--detach",
            "--add-host",
            &format!("{HOST_GATEWAY}:host-gateway"),
            // Ephemeral host ports, so concurrent runs don't collide.
            "--publish",
            "127.0.0.1::8080",
            "--publish",
            "127.0.0.1::9070",
            &image,
        ]);

        Self {
            ingress_url: format!("http://{}", host_port(&container_id, 8080)),
            admin_url: format!("http://{}", host_port(&container_id, 9070)),
            container_id,
        }
    }
}

impl Drop for RestateServer {
    fn drop(&mut self) {
        docker(&["rm", "--force", "--volumes", &self.container_id]);
    }
}

fn docker(args: &[&str]) -> String {
    let output = Command::new("docker")
        .args(args)
        .output()
        .unwrap_or_else(|err| panic!("failed to run `docker {}`: {err}", args.join(" ")));

    assert!(
        output.status.success(),
        "`docker {}` failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );

    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// The host `addr:port` a container port is published on.
fn host_port(container_id: &str, container_port: u16) -> String {
    let mapping = docker(&["port", container_id, &container_port.to_string()]);

    mapping
        .lines()
        .next()
        .unwrap_or_else(|| panic!("no host mapping for container port {container_port}"))
        .trim()
        .to_string()
}

/// Serves the Greeter service on an ephemeral port, returning the URL Restate should register.
async fn serve_greeter() -> String {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
        .await
        .expect("bind an ephemeral port");
    let port = listener
        .local_addr()
        .expect("listener has an address")
        .port();

    tokio::spawn(HttpServer::new(Endpoint::builder().bind(Greeter).build()).serve(listener));

    format!("http://{HOST_GATEWAY}:{port}")
}

struct Admin {
    client: reqwest::Client,
    admin_url: String,
}

impl Admin {
    /// Registers a service endpoint, returning its Restate deployment id.
    async fn register(&self, endpoint_url: &str) -> String {
        let resp = self
            .client
            .post(format!("{}/deployments", self.admin_url))
            .json(&json!({ "uri": endpoint_url }))
            .send()
            .await
            .expect("registration request");

        let status = resp.status();
        let body: serde_json::Value = resp.json().await.expect("registration response is json");
        assert!(
            status.is_success(),
            "registering {endpoint_url} failed: {body}"
        );

        body["id"]
            .as_str()
            .expect("deployment id in response")
            .to_string()
    }

    /// Runs the controller's query and folds it with the controller's own types.
    async fn list_deployments(&self) -> HashMap<String, bool> {
        self.query::<DeploymentQueryResult>(LIST_DEPLOYMENTS_QUERY)
            .await
            .into_deployments()
    }

    /// Queries, retrying only while the failure is a partition that isn't served here yet --
    /// so an unsettled cluster doesn't fail the test, but a schema mismatch does.
    async fn query<T: serde::de::DeserializeOwned>(&self, sql: &str) -> T {
        let deadline = Instant::now() + CONVERGE_TIMEOUT;

        loop {
            let transient = match self.try_query(sql).await {
                Ok(body) => {
                    return serde_json::from_str(&body).unwrap_or_else(|err| {
                        panic!("query response did not match the controller's types: {err}\n{body}")
                    });
                }
                Err(err) if is_partition_placement_error(&err) => err,
                Err(err) => panic!("{err}\nquery:{sql}"),
            };

            assert!(
                Instant::now() < deadline,
                "cluster never settled within {CONVERGE_TIMEOUT:?}: {transient}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn try_query(&self, sql: &str) -> Result<String, String> {
        let resp = self
            .client
            .post(format!("{}/query", self.admin_url))
            .header(reqwest::header::ACCEPT, "application/json")
            .json(&json!({ "query": sql }))
            .send()
            .await
            .map_err(|err| err.to_string())?;

        let status = resp.status();
        let body = resp.text().await.map_err(|err| err.to_string())?;

        if status.is_success() {
            Ok(body)
        } else {
            Err(format!("query failed ({status}): {body}"))
        }
    }
}

/// Whether a query failed only because the server isn't serving the partition (yet). Restate
/// itself calls this benign: it happens while partitions are being placed or transferred.
fn is_partition_placement_error(err: &str) -> bool {
    err.contains("doesn't exist on this node")
        || err.contains("node lookup for partition")
        // the admin port refusing connections while the server boots
        || err.contains("error sending request")
}

/// Polls until `condition` holds, panicking with `what` on timeout.
async fn await_ok<F, Fut>(what: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + CONVERGE_TIMEOUT;

    while Instant::now() < deadline {
        if condition().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    panic!("timed out after {CONVERGE_TIMEOUT:?} waiting for {what}");
}

#[tokio::test]
#[ignore = "needs docker; run with `just test-e2e`"]
async fn list_deployments_query_tracks_deployment_activity() {
    let server = RestateServer::start();
    let admin = Admin {
        client: reqwest::Client::new(),
        admin_url: server.admin_url.clone(),
    };

    // A cluster with nothing registered. The query still has to plan against the current
    // introspection schema, so a renamed table or column fails here rather than quietly
    // looking like an empty cluster.
    assert!(
        admin.list_deployments().await.is_empty(),
        "a fresh cluster has no deployments"
    );

    // The only deployment of a service is the latest for it, so: active.
    let v1 = admin.register(&serve_greeter().await).await;
    assert_eq!(
        admin.list_deployments().await,
        HashMap::from([(v1.clone(), true)])
    );

    // Invoke it to completion. `status != 'completed'` means a finished invocation must not
    // pin its deployment (restatedev/restate-operator#71) -- v1 stays active here only
    // because it is still the latest.
    let greeting = admin
        .client
        .post(format!("{}/Greeter/greet", server.ingress_url))
        .json(&"e2e")
        .send()
        .await
        .expect("greet invocation")
        .text()
        .await
        .expect("greet response");
    assert_eq!(greeting, "\"Greetings e2e\"");

    // Registering a second endpoint for the same service supersedes v1. Its one invocation is
    // completed, so nothing pins it: the controller is now free to tear v1's pods down.
    let v2 = admin.register(&serve_greeter().await).await;
    assert_eq!(
        admin.list_deployments().await,
        HashMap::from([(v1.clone(), false), (v2.clone(), true)]),
        "a superseded deployment with only completed invocations is inactive"
    );

    // Now the draining case: an in-flight invocation pinned to v2, which we then supersede.
    admin
        .client
        .post(format!("{}/Greeter/slow/send", server.ingress_url))
        .send()
        .await
        .expect("slow invocation")
        .error_for_status()
        .expect("slow invocation accepted");

    #[derive(serde::Deserialize)]
    struct Rows {
        rows: Vec<serde_json::Value>,
    }

    // An invocation only pins a deployment once it has started executing.
    await_ok("the slow invocation to pin v2", || async {
        let pinned: Rows = admin
            .query(&format!(
                "SELECT id FROM sys_invocation_status WHERE pinned_deployment_id = '{v2}' AND status != 'completed'"
            ))
            .await;
        !pinned.rows.is_empty()
    })
    .await;

    let v3 = admin.register(&serve_greeter().await).await;
    assert_eq!(
        admin.list_deployments().await,
        HashMap::from([(v1.clone(), false), (v2.clone(), true), (v3.clone(), true)]),
        "a superseded deployment is still active while an invocation is pinned to it"
    );

    // Once that invocation completes, v2 drains: the status filter flips it to inactive.
    await_ok("v2 to drain", || async {
        admin.list_deployments().await.get(&v2) == Some(&false)
    })
    .await;

    assert_eq!(
        admin.list_deployments().await,
        HashMap::from([(v1, false), (v2, false), (v3, true)])
    );
}
