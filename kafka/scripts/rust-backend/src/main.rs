use aws_config::BehaviorVersion;
use aws_sdk_sns::{Client as SnsClient, types::MessageAttributeValue};
use chrono::Utc;
use clap::{Parser, Subcommand};
use crossbeam_queue::SegQueue;
use env_logger;
use linfa::prelude::*;
use linfa_ensemble::{EnsembleLearner, EnsembleLearnerParams};
use linfa_trees::{DecisionTree, SplitQuality};
use log::{error, info};
use ndarray::{Array, Array1, Array2};
use ndarray_rand::RandomExt;
use ndarray_rand::rand_distr::Uniform as NdUniform;
use polars::prelude::*;
use rand::{
    self, Rng, SeedableRng,
    distributions::{Bernoulli, Uniform},
    rngs::SmallRng,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{BaseRecord, DefaultProducerContext, ThreadedProducer};
use reqwest::blocking::Client as ReqwestClient;
use serde_json::{self, Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tokio::runtime::Runtime;
use twilio::Client as TwilioClient;
use twilio::OutboundMessage;

struct EventProducer {
    producer: ThreadedProducer<DefaultProducerContext>,
    topic: String,
}

impl EventProducer {
    fn new(bootstrap_servers: &str, topic: &str) -> Self {
        let producer: ThreadedProducer<DefaultProducerContext> = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("acks", "all")
            .set("retries", "3")
            .create()
            .expect("Producer creation error");
        EventProducer {
            producer,
            topic: topic.to_string(),
        }
    }

    fn generate_event(&self, user_id: i32) -> serde_json::Value {
        let mut rng = rand::thread_rng();
        json!({
            "user_id": user_id,
            "action": (["login", "purchase", "view_page", "logout"][rng.gen_range(0..4)]),
            "timestamp": Utc::now().to_rfc3339(),
            "metadata": {
                "device": (["mobile", "desktop", "tablet"][rng.gen_range(0..3)]),
                "location": {
                    "lat": rng.gen_range(-90.0..90.0),
                    "lon": rng.gen_range(-180.0..180.0),
                },
                "session_duration": rng.gen_range(10..3600),
            }
        })
    }

    fn send_event(&self, event: &serde_json::Value) {
        let payload = event.to_string();
        let key = event["user_id"].to_string();
        let record = BaseRecord::to(&self.topic).payload(&payload).key(&key);
        match self.producer.send(record) {
            Ok(()) => println!("Event sent: {}", event),
            Err((e, _)) => println!("Error sending event: {}", e),
        }
    }

    fn simulate_events(&self, num_users: i32) {
        let mut rng = rand::thread_rng();
        loop {
            let user_id = rng.gen_range(1..=num_users);
            let event = self.generate_event(user_id);
            self.send_event(&event);
            thread::sleep(Duration::from_millis((rng.gen_range(100..1000)) as u64));
        }
    }
}

fn generate_synthetic_data(n_samples: usize) -> DataFrame {
    let mut rng = rand::thread_rng();
    df!(
        "session_duration" => &(0..n_samples).map(|_| rng.sample(Uniform::from(10..3600))).collect::<Vec<_>>(),
        "action_type" => &(0..n_samples).map(|_| (["login", "purchase", "view_page", "logout"][rng.gen_range(0..4)]).to_string()).collect::<Vec<_>>(),
        "device_type" => &(0..n_samples).map(|_| (["mobile", "desktop", "tablet"][rng.gen_range(0..3)]).to_string()).collect::<Vec<_>>(),
        "lat" => &Array::random(n_samples, NdUniform::new(-90.0, 90.0)).to_vec(),
        "lon" => &Array::random(n_samples, NdUniform::new(-180.0, 180.0)).to_vec(),
        "opened" => &(0..n_samples).map(|_| if rng.sample(Bernoulli::new(0.3).unwrap()) {1} else {0}).collect::<Vec<_>>(),
    ).unwrap()
}

fn series_to_dummies(
    series: &Series,
    separator: Option<&str>,
    drop_first: bool,
) -> PolarsResult<DataFrame> {
    let sep = separator.unwrap_or("_");
    let name = series.name();
    let ca = series.str()?;
    let unique_ca = ca.unique()?.drop_nulls();
    let mut uniques: Vec<String> = unique_ca
        .iter()
        .map(|opt| opt.unwrap().to_string())
        .collect();
    uniques.sort();
    if drop_first && !uniques.is_empty() {
        uniques.remove(0);
    }
    let mut cols: Vec<Series> = Vec::with_capacity(uniques.len());
    for cat in uniques {
        let col_name = format!("{}{}{}", name, sep, cat);
        let str_ca = series.str()?;
        let bool_ca = str_ca.equal(cat.as_str());
        let dummy_ca = bool_ca.cast(&DataType::Float64)?;
        let mut dummy = dummy_ca.into_series();
        dummy.rename(col_name.as_str().into());
        cols.push(dummy);
    }
    DataFrame::new(cols)
}

fn preprocess_data(df: &DataFrame) -> (Array2<f64>, Array1<usize>, Vec<String>) {
    let action_dummies =
        series_to_dummies(df.column("action_type").unwrap(), Some("_"), false).unwrap();
    let device_dummies =
        series_to_dummies(df.column("device_type").unwrap(), Some("_"), false).unwrap();
    let numerics = df
        .select(["session_duration", "lat", "lon", "opened"])
        .unwrap();
    let mut dummies = numerics.hstack(&action_dummies.get_columns()).unwrap();
    dummies = dummies.hstack(&device_dummies.get_columns()).unwrap();
    let feature_df = dummies.drop("opened").unwrap();
    let feature_names = feature_df
        .get_column_names_owned()
        .into_iter()
        .map(|s| s.to_string())
        .collect();
    let x = feature_df
        .to_ndarray::<Float64Type>(IndexOrder::C)
        .unwrap()
        .to_owned();
    let y = dummies
        .column("opened")
        .unwrap()
        .u32()
        .unwrap()
        .to_ndarray()
        .unwrap()
        .mapv(|x| x as usize);
    (x, y, feature_names)
}

fn train_model() {
    let df = generate_synthetic_data(10000);
    let (x, y, feature_names) = preprocess_data(&df);
    let dataset = Dataset::new(x, y);
    let (train, test) = dataset.split_with_ratio(0.8);
    let base = DecisionTree::<f64, usize>::params()
        .split_quality(SplitQuality::Gini)
        .max_depth(Some(10));
    let rng = SmallRng::seed_from_u64(42);
    let params = EnsembleLearnerParams::new_fixed_rng(base, rng)
        .ensemble_size(100)
        .bootstrap_proportion(0.7);
    let model = params.check().unwrap().fit(&train).unwrap();
    let pred = model.predict(&test);
    let accuracy = pred
        .iter()
        .zip(test.targets().iter())
        .filter(|(p, t)| p == t)
        .count() as f64
        / test.nsamples() as f64;
    println!("Model accuracy: {:.2}", accuracy);
    println!("Feature names: {:?}", feature_names);
}

struct NotificationConsumer {
    consumer: BaseConsumer,
    model: EnsembleLearner<DecisionTree<f64, usize>>,
    feature_names: Vec<String>,
    notification_queue: Arc<SegQueue<(i32, String, String)>>,
    sns_client: SnsClient,
    twilio_client: TwilioClient,
    push_endpoint: String,
    push_headers: reqwest::header::HeaderMap,
    rt: Runtime,
}

impl NotificationConsumer {
    fn new(bootstrap_servers: &str, topic: &str, group_id: &str) -> Self {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("group.id", group_id)
            .set("bootstrap.servers", bootstrap_servers)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .create()
            .expect("Consumer creation failed");
        consumer.subscribe(&[topic]).unwrap();
        let rt = Runtime::new().unwrap();
        let config = rt.block_on(aws_config::defaults(BehaviorVersion::latest()).load());
        let sns_client = SnsClient::new(&config);
        let twilio_client = TwilioClient::new("TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN");
        let mut push_headers = reqwest::header::HeaderMap::new();
        push_headers.insert("Authorization", "key=YOUR_FCM_SERVER_KEY".parse().unwrap());
        push_headers.insert("Content-Type", "application/json".parse().unwrap());
        let df = generate_synthetic_data(10000);
        let (x, y, feature_names) = preprocess_data(&df);
        let dataset = Dataset::new(x, y);
        let train = dataset;
        let base = DecisionTree::<f64, usize>::params()
            .split_quality(SplitQuality::Gini)
            .max_depth(Some(10));
        let rng = SmallRng::seed_from_u64(42);
        let params = EnsembleLearnerParams::new_fixed_rng(base, rng)
            .ensemble_size(100)
            .bootstrap_proportion(0.7);
        let model = params.check().unwrap().fit(&train).unwrap();
        NotificationConsumer {
            consumer,
            model,
            feature_names,
            notification_queue: Arc::new(SegQueue::new()),
            sns_client,
            twilio_client,
            push_endpoint: "https://fcm.googleapis.com/fcm/send".to_string(),
            push_headers,
            rt,
        }
    }
    
    fn preprocess_event(&self, event: &Value) -> Array2<f64> {
        let metadata = &event["metadata"];
        let df = df!(
            "session_duration" => &[metadata["session_duration"].as_i64().unwrap() as f64],
            "action_type" => &[(event["action"].as_str().unwrap().to_string())],
            "device_type" => &[(metadata["device"].as_str().unwrap().to_string())],
            "lat" => &[metadata["location"]["lat"].as_f64().unwrap()],
            "lon" => &[metadata["location"]["lon"].as_f64().unwrap()],
        )
        .unwrap();
        let action_dummies =
            series_to_dummies(df.column("action_type").unwrap(), Some("_"), false).unwrap();
        let device_dummies =
            series_to_dummies(df.column("device_type").unwrap(), Some("_"), false).unwrap();
        let numerics = df.select(["session_duration", "lat", "lon"]).unwrap();
        let mut dummies = numerics.hstack(&action_dummies.get_columns()).unwrap();
        dummies = dummies.hstack(&device_dummies.get_columns()).unwrap();
        let mut row = vec![0.0; self.feature_names.len()];
        for (i, name) in self.feature_names.iter().enumerate() {
            if let Ok(s) = dummies.column(name) {
                row[i] = s.f64().unwrap().get(0).unwrap_or(0.0);
            }
        }
        Array2::from_shape_vec((1, self.feature_names.len()), row).unwrap()
    }
    
    fn run(&self) {
        let queue = self.notification_queue.clone();
        let sns_client = self.sns_client.clone();
        let twilio_client = self.twilio_client.clone();
        let push_endpoint = self.push_endpoint.clone();
        let push_headers = self.push_headers.clone();
        let _handle = thread::spawn(move || {
            let rt = Runtime::new().unwrap();
            loop {
                if let Some((user_id, message, channel)) = queue.pop() {
                    match channel.as_str() {
                        "email" => {
                            let mut attributes = HashMap::new();
                            attributes.insert(
                                "user_id".to_string(),
                                MessageAttributeValue::builder()
                                    .data_type("String")
                                    .string_value(user_id.to_string())
                                    .build()
                                    .unwrap(),
                            );
                            let res = rt.block_on(
                                sns_client
                                    .publish()
                                    .topic_arn(
                                        "arn:aws:sns:us-east-1:ACCOUNT_ID:notification-topic",
                                    )
                                    .message(&message)
                                    .subject("Notification")
                                    .set_message_attributes(Some(attributes))
                                    .send(),
                            );
                            if res.is_ok() {
                                info!("Email sent to user {}", user_id);
                            } else {
                                error!("Error sending email: {:?}", res.unwrap_err());
                            }
                        }
                        "sms" => {
                            let to = format!("+1{}", user_id);
                            let outbound = OutboundMessage::new("+1234567890", &to, &message);
                            let res = rt.block_on(twilio_client.send_message(outbound));
                            if res.is_ok() {
                                info!("SMS sent to user {}", user_id);
                            } else {
                                error!("Error sending SMS: {:?}", res.unwrap_err());
                            }
                        }
                        "push" => {
                            let payload = json!({
                                "to": format!("/topics/user_{}", user_id),
                                "notification": {"title": "Notification", "body": message}
                            });
                            let client = ReqwestClient::new();
                            let res = client
                                .post(&push_endpoint)
                                .headers(push_headers.clone())
                                .json(&payload)
                                .send();
                            if res.is_ok() {
                                info!("Push sent to user {}", user_id);
                            } else {
                                error!("Error sending push: {:?}", res.unwrap_err());
                            }
                        }
                        _ => {}
                    }
                }
            }
        });
        loop {
            match self.consumer.poll(Duration::from_millis(100)) {
                Some(Ok(m)) => {
                    let event: Value = serde_json::from_slice(m.payload().unwrap()).unwrap();
                    let features = self.preprocess_event(&event);
                    let dataset = Dataset::new(features.clone(), Array1::zeros(1));
                    let pred = self.model.predict(&dataset);
                    let prediction = pred[0];
                    info!(
                        "Prediction for user_id {}: {}",
                        event["user_id"], prediction
                    );
                    if prediction == 1 {
                        let user_id = event["user_id"].as_i64().unwrap() as i32;
                        let message = format!(
                            "New notification: {} at {}",
                            event["action"], event["timestamp"]
                        );
                        let channel = ["email", "sms", "push"][rand::thread_rng().gen_range(0..3)]
                            .to_string();
                        self.notification_queue.push((user_id, message, channel));
                    }
                    self.consumer
                        .commit_message(&m, rdkafka::consumer::CommitMode::Sync)
                        .unwrap();
                }
                Some(Err(e)) => error!("Error processing event: {}", e),
                None => {}
            }
        }
    }
}

#[derive(Parser)]
#[command(version = "0.1.0", about = "Combined Kafka-ML-Notification System")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Producer,
    Train,
    Consumer,
}

fn main() {
    let args = Cli::parse();
    match args.command {
        Commands::Producer => {
            let producer = EventProducer::new("localhost:9092", "user_events");
            let handle = thread::spawn(move || producer.simulate_events(100));
            thread::sleep(Duration::from_secs(3600));
            handle.join().unwrap();
        }
        Commands::Train => {
            train_model();
        }
        Commands::Consumer => {
            env_logger::init();
            let consumer =
                NotificationConsumer::new("localhost:9092", "user_events", "notification_group");
            consumer.run();
        }
    }
}
