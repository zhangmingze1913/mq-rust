use std::collections::HashSet;
use std::env;
use std::time::{Duration, Instant};

use rocketmq::conf::{ClientOption, ProducerOption, SimpleConsumerOption};
use rocketmq::model::common::{FilterExpression, FilterType};
use rocketmq::model::message::MessageBuilder;
use rocketmq::{Producer, SimpleConsumer};

fn env_or(key: &str, fallback: &str) -> String {
    env::var(key).unwrap_or_else(|_| fallback.to_string())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoints = env::var("ROCKETMQ_ENDPOINT")
        .map_err(|_| "ROCKETMQ_ENDPOINT is required".to_string())?;
    let topic = env_or("TOPIC", "clients-rust-topic");
    let group = env_or("GROUP", "clients-rust-group");
    let count: usize = env_or("COUNT", "100").parse()?;

    let mut producer_option = ProducerOption::default();
    producer_option.set_topics(vec![topic.clone()]);
    let mut client_option = ClientOption::default();
    client_option.set_access_url(endpoints.clone());
    client_option.set_enable_tls(false);
    let mut producer = Producer::new(producer_option, client_option.clone())?;
    producer.start().await?;
    let start = Instant::now();
    for i in 0..count {
        let message = MessageBuilder::builder()
            .set_topic(topic.clone())
            .set_tag("rs-smoke")
            .set_body(format!("rs-{i}").into_bytes())
            .build()?;
        producer.send(message).await?;
    }
    let elapsed = start.elapsed().as_millis().max(1);
    println!(
        "RUST_SEND ok={count} failed=0 ms={elapsed} tps={}",
        count as u128 * 1000 / elapsed
    );
    producer.shutdown().await?;

    let mut consumer_option = SimpleConsumerOption::default();
    consumer_option.set_topics(vec![topic.clone()]);
    consumer_option.set_consumer_group(group);
    let mut consumer = SimpleConsumer::new(consumer_option, client_option)?;
    consumer.start().await?;
    let expression = FilterExpression::new(FilterType::Tag, "*");
    let mut seen = HashSet::new();
    let mut got = 0usize;
    let deadline = Instant::now() + Duration::from_secs(30);
    while got < count && Instant::now() < deadline {
        let messages = consumer
            .receive_with(topic.clone(), &expression, 16, Duration::from_secs(20))
            .await?;
        for message in &messages {
            seen.insert(String::from_utf8_lossy(message.body()).to_string());
            consumer.ack(message).await?;
            got += 1;
        }
    }
    consumer.shutdown().await?;
    println!(
        "RUST_RECV got={got} unique={} expected={count}",
        seen.len()
    );
    if got < count || seen.len() < count {
        std::process::exit(1);
    }
    Ok(())
}
