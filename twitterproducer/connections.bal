import ballerina/http;
import ballerinax/kafka;

final kafka:Producer kafkaProducer = check new (kafka:DEFAULT_URL);
final http:Client httpClient = check new ("http://localhost:9090/mock-twitter-server");
