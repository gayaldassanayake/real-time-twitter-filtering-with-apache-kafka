
function filterTweets(KafkaAnydataConsumer[] messages) returns Tweet[] => from var messagesItem in messages
    where messagesItem.value.text.includes("MegaMart")
    select messagesItem.value;
