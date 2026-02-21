use std::time::Duration;

use monk_sdk::{BufferConfig, ClientConfig, Event, MonkClient, MonkError, RetryConfig};

#[tokio::test]
async fn close_prevents_future_buffered_ingest_calls() {
    let client = MonkClient::builder()
        .base_url("https://events.monk.dev")
        .api_key("mk_test_123")
        .build()
        .expect("client should build");

    client.close();

    let err = client
        .ingest_buffered(
            Event::builder()
                .customer_id("cust_123")
                .event_name("api_call")
                .build()
                .expect("event should build"),
        )
        .await
        .expect_err("buffered ingest must fail after close");

    match err {
        MonkError::Validation(msg) => assert!(msg.contains("buffer closed")),
        other => panic!("unexpected error variant: {other}"),
    }
}

#[tokio::test]
async fn from_config_builds_client() {
    let config = ClientConfig {
        base_url: "https://events.monk.dev".to_string(),
        api_key: "mk_test_123".to_string(),
        timeout: Duration::from_secs(5),
        retry: RetryConfig::default(),
        buffer: BufferConfig::default(),
    };

    MonkClient::from_config(config).expect("config-based constructor should build");
}
