import ballerina/http;
import ballerina/random;
import ballerina/time;

listener http:Listener httpDefaultListener = http:getDefaultListener();

service /mock\-twitter\-server on httpDefaultListener {
    resource function get tweets() returns error|Tweet[] {
        do {
            Tweet[] response = [];
            int i = 0;
            while i < 20 {
                int id = check random:createIntInRange(1, 100000);
                int userId = check random:createIntInRange(1, 100000);
                int followersCount = check random:createIntInRange(1, 1000000);
                int followingCount = check random:createIntInRange(1, 100000);
                int tweetCount = check random:createIntInRange(1, 100000);
                int listedCount = check random:createIntInRange(1, 100000);
                time:Utc currentUtc = time:utcNow();
                string utcString = time:utcToString(currentUtc);
                string text = "An SQL query went into a bar. He walked up to two tables and said, Hi, can I join you?"
;

                // 
                // Make 20% of the tweets related to MegaMart

                if check random:createIntInRange(0, 10) < 2 {
                    text = "I shopped at MegaMart and the experience was amazing";
                }
                Tweet tweet = {created_at: utcString, id: id, text: text, user: {id: userId, screen_name: "johndoe", location: "Beverly Hills", url: "twitter.com/@johndoe", description: "a developer account", public_metrics: {followers_count: followersCount, tweet_count: tweetCount, following_count: followingCount, listed_count: listedCount}, name: "John Doe"}};
                response[i] = tweet;
                i = i + 1;

            }
            return response;
        } on fail error err {
            // handle error
            return error("unhandled error", err);
        }
    }

}
