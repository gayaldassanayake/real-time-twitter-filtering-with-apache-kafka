import ballerina/log;
import ballerinax/kafka;

listener kafka:Listener kafkaListener = new (bootstrapServers = kafka:DEFAULT_URL, topics = "tweets", groupId = "notification-service");

service kafka:Service on kafkaListener {
    remote function onConsumerRecord(KafkaAnydataConsumer[] messages, kafka:Caller caller) returns error? {
        do {
            Tweet[] mentionedTweets = filterTweets(messages);
            foreach Tweet tweet in mentionedTweets {
                check kafkaProducer->send({
                    topic: "notifications",
                    value: tweet
                });
                log:printInfo(string `notifications sent for the tweet ${tweet.id}`);
            }

        } on fail error err {
            // handle error
            return error("unhandled error", err);
        }
    }

}
