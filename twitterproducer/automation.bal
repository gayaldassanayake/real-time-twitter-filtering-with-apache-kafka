import ballerina/lang.runtime;
import ballerina/log;

public function main() returns error? {
    do {
        while true {
            Tweet[] response = check httpClient->get("/tweets");
            foreach Tweet tweet in response {
                string message = tweet.toJsonString();
                check kafkaProducer->send({
                    topic: "tweets",
                    value: message
                });
                log:printInfo(string `tweet: ${tweet.id} published`);
            }
            runtime:sleep(10);
        }
    } on fail error e {
        log:printError("Error occurred", 'error = e);
        return e;
    }
}
