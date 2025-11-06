import ballerinax/kafka;

type Public_metrics record {|
    int followers_count;
    int following_count;
    int tweet_count;
    int listed_count;
|};

type User record {|
    int id;
    string name;
    string screen_name;
    string location;
    string url;
    string description;
    Public_metrics public_metrics;
|};

type Tweet record {|
    string created_at;
    int id;
    string text;
    User user;
|};

type KafkaAnydataConsumer record {|
    *kafka:AnydataConsumerRecord;
    Tweet value;
|};
