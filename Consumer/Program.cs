using Confluent.Kafka;
using MongoDB.Bson;
using MongoDB.Driver;

var kafkaConfig = new ConsumerConfig
{
    BootstrapServers = "127.0.0.1:9092",
    GroupId = "mongo-csharp-group",
    AutoOffsetReset = AutoOffsetReset.Earliest
};

// MongoDB setup
var mongoClient = new MongoClient("mongodb://localhost:27017");
var database = mongoClient.GetDatabase("kafka_db");
var collection = database.GetCollection<BsonDocument>("user_events");

using var consumer = new ConsumerBuilder<Ignore, string>(kafkaConfig).Build();
consumer.Subscribe("user-events");

Console.WriteLine("Listening for Kafka messages...");

while (true)
{
    var cr = consumer.Consume();

    var document = BsonDocument.Parse(cr.Message.Value);
    collection.InsertOne(document);

    Console.WriteLine($"Saved to MongoDB: {cr.Message.Value}");
}


// using Confluent.Kafka;
// using MongoDB.Bson;
// using MongoDB.Driver;

// var kafkaConfig = new ConsumerConfig
// {
//     BootstrapServers = "127.0.0.1:9092",
//     GroupId = "mongo-csharp-group",
//     AutoOffsetReset = AutoOffsetReset.Earliest
// };

// var mongoClient = new MongoClient("mongodb://localhost:27017");
// var database = mongoClient.GetDatabase("kafka_db");
// var collection = database.GetCollection<BsonDocument>("user_events");

// using var consumer = new ConsumerBuilder<Ignore, string>(kafkaConfig).Build();
// consumer.Subscribe("user-events");

// Console.WriteLine("🚀 Listening for Kafka messages...");

// while (true)
// {
//     try
//     {
//         var cr = consumer.Consume();

//         var document = BsonDocument.Parse(cr.Message.Value);
//         document["processedAt"] = DateTime.UtcNow;

//         var filter = Builders<BsonDocument>.Filter.Eq("orderId", document.GetValue("orderId", ""));
//         var update = new BsonDocument("$set", document);

//         collection.UpdateOne(filter, update, new UpdateOptions { IsUpsert = true });

//         Console.WriteLine($"✅ Stored orderId={document.GetValue("orderId", "N/A")}");
//     }
//     catch (ConsumeException e)
//     {
//         Console.WriteLine($"❌ Kafka error: {e.Error.Reason}");
//     }
//     catch (Exception ex)
//     {
//         Console.WriteLine($"❌ Processing error: {ex.Message}");
//     }
// }