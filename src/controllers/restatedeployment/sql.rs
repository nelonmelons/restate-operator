//! Introspection SQL the RestateDeployment controller runs against the Restate admin
//! `/query` endpoint.
//!

use serde::Deserialize;
use std::collections::HashMap;

/// Lists every registered deployment, flagging those that are still the latest for some
/// service, or still have a not-yet-completed invocation pinned to them. The controller
/// keeps the ReplicaSets / Knative Configurations of flagged deployments alive, and only
/// tears down (and deregisters) the ones that come back inactive.
pub const LIST_DEPLOYMENTS_QUERY: &str = r#"
            WITH active_deployments AS (
                SELECT DISTINCT deployment_id as id
                FROM sys_service
                WHERE deployment_id IS NOT NULL
                UNION
                SELECT DISTINCT pinned_deployment_id as id
                FROM sys_invocation_status
                WHERE pinned_deployment_id IS NOT NULL AND status != 'completed'
            )
            SELECT d.id as deployment_id,
                   a.id IS NOT NULL as active
            FROM sys_deployment d
            LEFT JOIN active_deployments a ON d.id = a.id;
        "#;

#[derive(Deserialize)]
pub struct DeploymentQueryResult {
    pub rows: Vec<DeploymentQueryResultRow>,
}

#[derive(Deserialize)]
pub struct DeploymentQueryResultRow {
    pub deployment_id: String,
    pub active: bool,
}

impl DeploymentQueryResult {
    /// Deployment id -> active. Two rows for one deployment id shouldn't happen; if it
    /// does, treat the deployment as active so we never tear down something in use.
    pub fn into_deployments(self) -> HashMap<String, bool> {
        let mut deployments = HashMap::with_capacity(self.rows.len());

        for row in self.rows {
            deployments
                .entry(row.deployment_id)
                .and_modify(|active| *active |= row.active)
                .or_insert(row.active);
        }

        deployments
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_rows_resolve_to_active() {
        let result = DeploymentQueryResult {
            rows: vec![
                DeploymentQueryResultRow {
                    deployment_id: "dp_1".into(),
                    active: false,
                },
                DeploymentQueryResultRow {
                    deployment_id: "dp_1".into(),
                    active: true,
                },
                DeploymentQueryResultRow {
                    deployment_id: "dp_2".into(),
                    active: false,
                },
            ],
        };

        let deployments = result.into_deployments();

        assert_eq!(deployments.get("dp_1"), Some(&true));
        assert_eq!(deployments.get("dp_2"), Some(&false));
    }
}
