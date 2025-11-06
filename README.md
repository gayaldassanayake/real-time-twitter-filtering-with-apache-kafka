# Real-time Twitter Filtering and Notification Pipeline with Apache Kafka

A real-time brand monitoring and notification system built with Ballerina and Apache Kafka that helps MegaMart's social media team stay on top of brand mentions across social media.

## Overview

This project demonstrates an event-driven architecture for processing and filtering Twitter streams in real-time. The system continuously monitors tweets, identifies brand mentions, and routes them to appropriate notification channels.

## Architecture

```
+------------------+
|  Mock Twitter    |
|     Server       |---- All tweets --->+
+------------------+                    |
                                        v
                              +------------------+
                              |    Twitter       |
                              |    Producer      |
                              +------------------+
                                        |
                                        | Publish all tweets
                                        v
                              +-------------------------------+
                              |   Kafka Message Broker        |
                              |                               |
                              |  +------------------------+   |
                              |  |   Topic: "tweets"      |<--+--- Twitter Producer
                              |  +------------------------+   |
                              |            |                  |
                              |            | Subscribe        |
                              |            v                  |
                              |  +------------------------+   |
                              |  | Topic: "notifications" |<--+--- Brand Notifier
                              |  +------------------------+   |     (MegaMart mentions only)
                              +-------------------------------+
                                        |
                                        | Subscribe
                                        v
                              +------------------+
                              |  Notification    |
                              |   Consumers      |
                              |                  |
                              | - Email          |
                              | - Slack          |
                              | - SMS            |
                              +------------------+
```

## Business Scenario

MegaMart is a supermarket chain with hundreds of locations across the country. Like any major retail brand, MegaMart is frequently mentioned on social media - from customer reviews and shopping experiences to complaints, questions, and recommendations.

The MegaMart social media team needs to respond quickly to customer feedback, address concerns, and engage with their community. However, manually monitoring Twitter for brand mentions is time-consuming and inefficient. This automated system filters the constant stream of tweets and immediately notifies them whenever MegaMart is mentioned, allowing them to:

- Respond quickly to customer complaints before they escalate
- Engage with positive feedback to build brand loyalty
- Track brand sentiment in real-time

## Components

### 1. Mock Twitter Server (`mocktwitterserver/`)

A mock HTTP service that simulates the Twitter API for testing purposes.

**Features:**
- Generates 20 random tweets per request
- 20% of tweets contain references to "MegaMart"
- Returns realistic tweet structures with user data and metrics
- Runs on `http://localhost:9090/mock-twitter-server`

**Key Files:**
- `main.bal` - HTTP service endpoint at `/tweets`

### 2. Twitter Producer (`twitterproducer/`)

Continuously polls the mock Twitter server and publishes all tweets to Kafka.

**Features:**
- Polls Twitter API every 10 seconds
- Publishes all tweets to the `tweets` Kafka topic
- Acts as the data ingestion layer
- Handles JSON serialization of tweet data

**Key Files:**
- `main.bal` - Main automation loop
- `automation.bal` - Polling and publishing logic
- `connections.bal` - Kafka producer and HTTP client configuration
- `types.bal` - Tweet data type definitions

**Data Flow:**
1. Fetches tweets from mock Twitter server
2. Converts each tweet to JSON
3. Publishes to Kafka topic `tweets`
4. Logs each published tweet
5. Sleeps for 10 seconds before next poll

### 3. Brand Notifier (`brandnotifier/`)

Consumes tweets from Kafka, filters for MegaMart mentions, and publishes to notifications topic.

**Features:**
- Consumes tweets from the `tweets` topic in real-time
- Filters tweets mentioning "MegaMart"
- Publishes filtered tweets to the `notifications` topic
- Uses Kafka consumer group `notification-service`

**Key Files:**
- `main.bal` - Kafka consumer service
- `data_mappings.bal` - Tweet filtering logic
- `connections.bal` - Kafka producer configuration
- `types.bal` - Tweet and Kafka consumer data types

**Filtering Logic:**
```ballerina
function filterTweets(KafkaAnydataConsumer[] messages) returns Tweet[] =>
    from var messagesItem in messages
    where messagesItem.value.text.includes("MegaMart")
    select messagesItem.value;
```

## Data Model

### Tweet
```ballerina
type Tweet record {|
    string created_at;
    int id;
    string text;
    User user;
|};
```

### User
```ballerina
type User record {|
    int id;
    string name;
    string screen_name;
    string location;
    string url;
    string description;
    Public_metrics public_metrics;
|};
```

### Public_metrics
```ballerina
type Public_metrics record {|
    int followers_count;
    int following_count;
    int tweet_count;
    int listed_count;
|};
```

## Prerequisites

Before running this project, ensure you have:

1. **Ballerina** - Install from [ballerina.io](https://ballerina.io)
2. **Apache Kafka** - Local Kafka server running
3. **Docker** (optional) - For running Kafka in containers

## Setup Instructions

### 1. Start Apache Kafka

Follow the [Apache Kafka Quickstart](https://kafka.apache.org/quickstart) to start a local Kafka server, or use Docker:

```bash
# Using Docker Compose (example)
docker-compose up -d
```

The default configuration expects Kafka to be running on `localhost:9092`.

### 2. Create Required Kafka Topics

```bash
# Create the tweets topic
kafka-topics --create --topic tweets --bootstrap-server localhost:9092

# Create the notifications topic
kafka-topics --create --topic notifications --bootstrap-server localhost:9092
```

### 3. Run Mock Twitter Server

```bash
cd mocktwitterserver
bal run
```

The server will start on `http://localhost:9090/mock-twitter-server`.

### 4. Run Twitter Producer

```bash
cd twitterproducer
bal run
```

You should see logs indicating tweets are being published:
```
tweet: 12345 published
tweet: 67890 published
...
```

### 5. Run Brand Notifier

```bash
cd brandnotifier
bal run
```

You should see logs when MegaMart mentions are detected:
```
notifications sent for the tweet 54321
notifications sent for the tweet 98765
...
```

## Testing the System

### 1. Verify Tweet Production

Check that tweets are being published to the `tweets` topic:

```bash
kafka-console-consumer --topic tweets --from-beginning --bootstrap-server localhost:9092
```

### 2. Verify Filtered Notifications

Check that only MegaMart mentions are in the `notifications` topic:

```bash
kafka-console-consumer --topic notifications --from-beginning --bootstrap-server localhost:9092
```

All messages in this topic should contain "MegaMart" in the text field.

### 3. Monitor Logs

Watch the console output from each service to see the real-time processing:

- **Mock Twitter Server**: HTTP requests received
- **Twitter Producer**: Tweets published to Kafka
- **Brand Notifier**: MegaMart mentions detected and forwarded

## Configuration

### Kafka Bootstrap Server

By default, all services connect to `localhost:9092`. To change this, update the connection configuration in each service's `connections.bal` file:

```ballerina
final kafka:Producer kafkaProducer = check new ("your-kafka-server:9092");
```

### Mock Twitter Server URL

To change the mock server URL, update `twitterproducer/connections.bal`:

```ballerina
final http:Client httpClient = check new ("http://your-server:port/path");
```

### Polling Interval

To adjust how often the Twitter Producer polls for tweets, modify the sleep duration in `twitterproducer/automation.bal`:

```ballerina
runtime:sleep(10); // Sleep for 10 seconds
```

### Brand Keywords

To filter for different keywords, modify the filter function in `brandnotifier/data_mappings.bal`:

```ballerina
function filterTweets(KafkaAnydataConsumer[] messages) returns Tweet[] =>
    from var messagesItem in messages
    where messagesItem.value.text.includes("YourBrand")
    select messagesItem.value;
```

## Project Structure

```
.
├── README.md
├── mocktwitterserver/
│   ├── Ballerina.toml
│   ├── Dependencies.toml
│   └── main.bal
├── twitterproducer/
│   ├── Ballerina.toml
│   ├── Dependencies.toml
│   ├── main.bal
│   ├── automation.bal
│   ├── connections.bal
│   └── types.bal
└── brandnotifier/
    ├── Ballerina.toml
    ├── Dependencies.toml
    ├── main.bal
    ├── connections.bal
    ├── data_mappings.bal
    └── types.bal
```

## Extending the System

### Adding Notification Consumers

The `notifications` topic can be consumed by multiple services to send alerts through different channels:

**Email Consumer:**
```ballerina
service kafka:Service on new kafka:Listener(...) {
    remote function onConsumerRecord(Tweet[] tweets) {
        foreach Tweet tweet in tweets {
            // Send email notification
        }
    }
}
```

**Slack Consumer:**
```ballerina
service kafka:Service on new kafka:Listener(...) {
    remote function onConsumerRecord(Tweet[] tweets) {
        foreach Tweet tweet in tweets {
            // Post to Slack channel
        }
    }
}
```

**SMS Consumer:**
```ballerina
service kafka:Service on new kafka:Listener(...) {
    remote function onConsumerRecord(Tweet[] tweets) {
        foreach Tweet tweet in tweets {
            // Send SMS notification
        }
    }
}
```

### Adding Multiple Brand Filters

To monitor multiple brands, you can:

1. Create separate topics for each brand
2. Run multiple Brand Notifier instances with different filters
3. Use routing keys or headers to categorize notifications

## Troubleshooting

### Connection Refused Error

If you see connection errors, ensure:
- Kafka is running on `localhost:9092`
- Mock Twitter server is running on `localhost:9090`
- No firewall is blocking the connections

### No Messages in Topics

If topics are empty:
1. Verify the Twitter Producer is running
2. Check that topics were created successfully
3. Review logs for any error messages

### Duplicate Messages

If you see duplicate notifications:
- Ensure only one instance of each service is running
- Check that consumer group IDs are configured correctly
- Verify Kafka consumer offsets

## Performance Considerations

- **Polling Interval**: Adjust based on tweet volume and API rate limits
- **Batch Size**: Configure Kafka producer/consumer batch sizes for optimal throughput
- **Consumer Groups**: Scale horizontally by adding more consumer instances
- **Message Retention**: Configure Kafka topic retention based on storage requirements

---

**Built with Ballerina** - A cloud-native programming language for integration
