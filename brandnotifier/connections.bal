import ballerinax/kafka;

final kafka:Producer kafkaProducer = check new (kafka:DEFAULT_URL);
