use std::time::Duration;

use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};

/// One row from `GET /internal/dca/due-strategies` on the Tokenoversity-BE
/// API. Field names mirror `DueDCAStrategyView` in
/// `libs/strategies/src/api/facade.go`.
#[derive(Debug, Deserialize)]
struct DueStrategy {
    #[serde(rename = "strategyId")]
    strategy_id: String,
    #[serde(rename = "nextRunAt")]
    next_run_at: String,
    #[serde(rename = "idempotencyKey")]
    idempotency_key: String,
}

#[derive(Debug, Deserialize)]
struct DueStrategiesResponse {
    strategies: Vec<DueStrategy>,
}

/// Body for `POST /internal/dca/strategies/{id}/trigger`. `idempotencyKey`
/// must be the exact value returned by `due-strategies` so the API's
/// `strategy_signals` dedupe matches even if this scheduler retries.
#[derive(Debug, Serialize)]
struct TriggerRequest<'a> {
    #[serde(rename = "scheduledFor")]
    scheduled_for: &'a str,
    #[serde(rename = "idempotencyKey")]
    idempotency_key: &'a str,
}

#[derive(Debug, Deserialize)]
struct TriggerResponse {
    duplicate: bool,
    #[serde(rename = "runId")]
    run_id: Option<String>,
    status: Option<String>,
    #[serde(rename = "executionId")]
    execution_id: Option<String>,
    error: Option<String>,
}

struct Config {
    base_url: String,
    service_key: String,
    poll_interval: Duration,
}

impl Config {
    fn from_env() -> anyhow::Result<Self> {
        let base_url =
            std::env::var("API_BASE_URL").unwrap_or_else(|_| "http://localhost:8080".to_string());
        let service_key = std::env::var("INTERNAL_SCHEDULER_KEY").map_err(|_| {
            anyhow::anyhow!(
                "INTERNAL_SCHEDULER_KEY is required and must match the API's INTERNAL_SCHEDULER_KEY"
            )
        })?;
        let poll_interval_secs: u64 = std::env::var("POLL_INTERVAL_SECONDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60);
        Ok(Self {
            base_url,
            service_key,
            poll_interval: Duration::from_secs(poll_interval_secs),
        })
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let config = Config::from_env()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;

    info!(
        base_url = %config.base_url,
        interval_secs = config.poll_interval.as_secs(),
        "dca scheduler starting"
    );

    let mut ticker = tokio::time::interval(config.poll_interval);
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                if let Err(err) = run_once(&client, &config).await {
                    error!(error = %err, "scheduler cycle failed");
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("shutdown signal received, exiting");
                break;
            }
        }
    }
    Ok(())
}

async fn run_once(client: &reqwest::Client, config: &Config) -> anyhow::Result<()> {
    let due = fetch_due_strategies(client, config).await?;
    info!(count = due.len(), "fetched due dca strategies");
    for strategy in due {
        // Each strategy is dispatched independently: one failing trigger must
        // not block the rest of the batch, and CompleteSignal on the API side
        // already advances the schedule regardless of outcome.
        if let Err(err) = trigger_strategy(client, config, &strategy).await {
            error!(strategy_id = %strategy.strategy_id, error = %err, "failed to trigger dca strategy");
        }
    }
    Ok(())
}

async fn fetch_due_strategies(
    client: &reqwest::Client,
    config: &Config,
) -> anyhow::Result<Vec<DueStrategy>> {
    let url = format!(
        "{}/internal/dca/due-strategies",
        config.base_url.trim_end_matches('/')
    );
    let resp = client
        .get(&url)
        .header("X-Internal-Service-Key", &config.service_key)
        .send()
        .await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("due-strategies request failed: {status} {body}");
    }
    Ok(resp.json::<DueStrategiesResponse>().await?.strategies)
}

async fn trigger_strategy(
    client: &reqwest::Client,
    config: &Config,
    strategy: &DueStrategy,
) -> anyhow::Result<()> {
    let url = format!(
        "{}/internal/dca/strategies/{}/trigger",
        config.base_url.trim_end_matches('/'),
        strategy.strategy_id
    );
    let body = TriggerRequest {
        scheduled_for: &strategy.next_run_at,
        idempotency_key: &strategy.idempotency_key,
    };
    let resp = client
        .post(&url)
        .header("X-Internal-Service-Key", &config.service_key)
        .json(&body)
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!("trigger request failed: {status} {text}");
    }
    match serde_json::from_str::<TriggerResponse>(&text) {
        Ok(parsed) if parsed.duplicate => {
            info!(strategy_id = %strategy.strategy_id, run_id = ?parsed.run_id, "trigger already processed (duplicate)");
        }
        Ok(parsed) => {
            if let Some(err) = &parsed.error {
                warn!(strategy_id = %strategy.strategy_id, run_id = ?parsed.run_id, error = %err, "trigger accepted but execution reported an error");
            } else {
                info!(
                    strategy_id = %strategy.strategy_id,
                    run_id = ?parsed.run_id,
                    status = ?parsed.status,
                    execution_id = ?parsed.execution_id,
                    "trigger dispatched"
                );
            }
        }
        Err(err) => {
            warn!(strategy_id = %strategy.strategy_id, error = %err, body = %text, "could not parse trigger response");
        }
    }
    Ok(())
}
